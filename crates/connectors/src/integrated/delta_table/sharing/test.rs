//! Tests of the Delta Sharing client against servers that run in the test
//! process: a mock HTTP server in the roles of the sharing server and of the
//! object store, and a TLS server that requires a client certificate in the
//! role of the token endpoint.

use super::*;
use crate::test::tls::TestPki;
use actix_web::dev::ServerHandle;
use actix_web::{App, HttpRequest, HttpResponse, HttpServer, web};
use deltalake::Path;
use deltalake::logstore::object_store::ObjectStoreExt;
use feldera_adapterlib::test::default_timeout;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpSocket;
use wiremock::matchers::{body_json, header, header_exists, method, path, path_regex, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// The REST path of the table `share.schema.table` under the endpoint path
/// `/prefix`.
const TABLE_PATH: &str = "/prefix/shares/share/schemas/schema/tables/table";

/// Sends a request again for as long as a test may wait. The server of a test
/// answers after a few attempts.
fn retry() -> RetryPolicy {
    RetryPolicy {
        delay: |_| Duration::from_micros(100),
        timeout: default_timeout(),
    }
}

/// Sends each request one time.
const NO_RETRY: RetryPolicy = RetryPolicy {
    delay: |_| Duration::from_micros(100),
    timeout: Duration::ZERO,
};

/// How many times a server of these tests fails before it answers.
const FAILURES: u64 = 5;

/// Storage options that make an S3 store send its requests to the mock
/// server.
const S3_OPTIONS: [(&str, &str); 3] = [
    ("aws_region", "us-west-1"),
    ("aws_endpoint", "{server}"),
    ("aws_allow_http", "true"),
];

fn config(endpoint: &str, auth: DeltaSharingAuth) -> DeltaSharingConfig {
    DeltaSharingConfig {
        endpoint: endpoint.parse().unwrap(),
        share: "share".to_string(),
        schema: "schema".to_string(),
        table: "table".to_string(),
        auth,
    }
}

/// A client for the mock sharing server, whose endpoint has a path and a
/// trailing slash.
fn client(server: &MockServer, auth: DeltaSharingAuth) -> SharingClient {
    client_with_retry(server, auth, retry())
}

fn client_with_retry(
    server: &MockServer,
    auth: DeltaSharingAuth,
    retry: RetryPolicy,
) -> SharingClient {
    SharingClient::with_http_client(
        &config(&format!("{}/prefix/", server.uri()), auth),
        Client::builder(),
        retry,
    )
    .unwrap()
}

fn bearer(token: &str) -> DeltaSharingAuth {
    DeltaSharingAuth::BearerToken(token.to_string())
}

/// A metadata answer in the delta response format.
fn metadata(location: &str, access_modes: serde_json::Value) -> String {
    let protocol = json!({"protocol": {"deltaProtocol": {"minReaderVersion": 3}}});
    let metadata = json!({"metaData": {
        "version": 4,
        "location": location,
        "accessModes": access_modes,
        "deltaMetadata": {"id": "f8d5c169", "partitionColumns": []},
    }});
    format!("{protocol}\n{metadata}\n")
}

/// Makes the mock server answer the metadata request of a client with
/// `token` with a table at `location`.
async fn mount_metadata(server: &MockServer, token: &str, location: &str) {
    Mock::given(method("GET"))
        .and(path(format!("{TABLE_PATH}/metadata")))
        .and(header("authorization", format!("Bearer {token}")))
        .respond_with(
            ResponseTemplate::new(200).set_body_string(metadata(location, json!(["url", "dir"]))),
        )
        .mount(server)
        .await;
}

/// Makes the mock server answer credential requests for `location` with
/// `credentials`, at most `times` times.
async fn mount_credentials(
    server: &MockServer,
    location: &str,
    credentials: serde_json::Value,
    times: u64,
) {
    Mock::given(method("POST"))
        .and(path(format!("{TABLE_PATH}/temporary-table-credentials")))
        .and(body_json(json!({"location": location})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"credentials": credentials})))
        .expect(times)
        .mount(server)
        .await;
}

/// An expiration time long before every run of the tests: 2000-01-01.
const EXPIRED: i64 = 946_684_800_000;
/// An expiration time long after every run of the tests: 2100-01-01.
const VALID: i64 = 4_102_444_800_000;

/// A token in the form of a JSON Web Token with the claims `claims`.
fn jwt(claims: serde_json::Value) -> String {
    format!(
        "{}.{}.signature",
        URL_SAFE_NO_PAD.encode(r#"{"alg":"RS256"}"#),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    )
}

#[test]
fn a_value_is_replaced_before_it_expires() {
    let seconds = |lifetime| usable_for(Duration::from_secs(lifetime)).as_secs();
    assert_eq!(seconds(3600), 3540);
    assert_eq!(seconds(120), 60);
    // Shorter than twice the margin: half of the lifetime.
    assert_eq!(seconds(100), 50);
    assert_eq!(seconds(0), 0);

    assert!(Cached::new((), None).is_usable());
    let century = Duration::from_secs(100 * 365 * 24 * 3600);
    assert!(Cached::new((), Some(century)).is_usable());
    assert!(!Cached::new((), Some(Duration::ZERO)).is_usable());
}

#[test]
fn only_a_jwt_has_claims_to_show() {
    let token = jwt(json!({"iss": "https://issuer", "sub": "me", "aud": ["a"], "exp": 1}));
    assert_eq!(
        token_claims(&token).unwrap(),
        r#"iss="https://issuer", sub="me", aud=["a"]"#
    );
    assert_eq!(token_claims("opaque-token"), None);
    assert_eq!(token_claims("a.b.c"), None);
}

#[tokio::test]
async fn the_location_is_read_from_the_metadata() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(format!("{TABLE_PATH}/metadata")))
        .and(header("authorization", "Bearer token-1"))
        .and(header_exists("delta-sharing-capabilities"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string(metadata("s3://bucket/dir/table", json!(["url", "dir"]))),
        )
        .expect(1)
        .mount(&server)
        .await;

    let location = client(&server, bearer("token-1"))
        .table_location()
        .await
        .unwrap();
    assert_eq!(location.name, "s3://bucket/dir/table");
    assert_eq!(location.url.as_str(), "s3://bucket/dir/table/");
}

/// The parquet response format has the same fields one level higher.
#[tokio::test]
async fn the_location_is_read_from_parquet_format_metadata() {
    let server = MockServer::start().await;
    let body = format!(
        "{}\n{}\n",
        json!({"protocol": {"minReaderVersion": 1}}),
        json!({"metaData": {
            "id": "f8d5c169",
            "location": "gs://bucket/table",
            "accessModes": ["dir"],
            "format": {"provider": "parquet"},
        }})
    );
    Mock::given(path(format!("{TABLE_PATH}/metadata")))
        .respond_with(ResponseTemplate::new(200).set_body_string(body))
        .mount(&server)
        .await;

    let location = client(&server, bearer("t")).table_location().await.unwrap();
    assert_eq!(location.name, "gs://bucket/table");
    assert_eq!(location.url.as_str(), "gs://bucket/table/");
}

#[tokio::test]
async fn a_table_without_directory_access_is_refused() {
    for access_modes in [json!(["url"]), json!(null)] {
        let server = MockServer::start().await;
        Mock::given(path(format!("{TABLE_PATH}/metadata")))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(metadata("s3://bucket/table", access_modes)),
            )
            .mount(&server)
            .await;

        let error = client(&server, bearer("t"))
            .table_location()
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("does not offer directory-based access to table 'share.schema.table'"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn a_table_with_auxiliary_locations_is_refused() {
    let server = MockServer::start().await;
    let body = json!({"metaData": {
        "location": "s3://bucket/table",
        "auxiliaryLocations": ["s3://other/table"],
        "accessModes": ["dir"],
    }});
    Mock::given(path(format!("{TABLE_PATH}/metadata")))
        .respond_with(ResponseTemplate::new(200).set_body_string(body.to_string()))
        .mount(&server)
        .await;

    let error = client(&server, bearer("t"))
        .table_location()
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("auxiliary locations"), "{error}");
}

/// A fixed token cannot be renewed, so the request is not sent again. The
/// error shows the claims of the token and not the token.
#[tokio::test]
async fn a_refused_fixed_token_is_reported_with_its_claims() {
    let server = MockServer::start().await;
    Mock::given(path(format!("{TABLE_PATH}/metadata")))
        .respond_with(
            ResponseTemplate::new(401)
                .set_body_json(json!({"errorCode": "UNAUTHENTICATED", "message": "bad token"})),
        )
        .expect(1)
        .mount(&server)
        .await;

    let token = jwt(json!({"iss": "https://issuer", "sub": "me", "aud": "sharing"}));
    let error = client(&server, bearer(&token))
        .table_location()
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("HTTP 401"), "{error}");
    assert!(error.contains("bad token"), "{error}");
    assert!(
        error.contains(r#"iss="https://issuer", sub="me", aud="sharing""#),
        "{error}"
    );
    assert!(!error.contains(&token), "{error}");
}

#[tokio::test]
async fn the_token_file_is_read_for_each_request() {
    let server = MockServer::start().await;
    mount_metadata(&server, "first", "s3://bucket/first").await;
    mount_metadata(&server, "second", "s3://bucket/second").await;

    let file = tempfile::NamedTempFile::new().unwrap();
    let path = file.path().to_str().unwrap().to_string();
    let client = client(&server, DeltaSharingAuth::TokenFile(path.clone()));

    std::fs::write(&path, "first\n").unwrap();
    assert_eq!(
        client.table_location().await.unwrap().name,
        "s3://bucket/first"
    );
    std::fs::write(&path, "second\n").unwrap();
    assert_eq!(
        client.table_location().await.unwrap().name,
        "s3://bucket/second"
    );

    std::fs::write(&path, "\n").unwrap();
    let error = client.table_location().await.unwrap_err().to_string();
    assert!(error.contains("is empty"), "{error}");
}

#[tokio::test]
async fn a_server_error_is_tried_again() {
    let server = MockServer::start().await;
    Mock::given(path(format!("{TABLE_PATH}/metadata")))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(FAILURES)
        .expect(FAILURES)
        .mount(&server)
        .await;
    mount_metadata(&server, "t", "s3://bucket/table").await;

    let location = client(&server, bearer("t")).table_location().await.unwrap();
    assert_eq!(location.name, "s3://bucket/table");
    assert_eq!(location.url.as_str(), "s3://bucket/table/");
}

/// When the time for more attempts is over, the client reports the answer of
/// the last attempt.
#[tokio::test]
async fn a_server_that_stays_down_is_an_error() {
    let server = MockServer::start().await;
    Mock::given(path(format!("{TABLE_PATH}/metadata")))
        .respond_with(ResponseTemplate::new(503).set_body_string("down for maintenance"))
        .expect(1)
        .mount(&server)
        .await;

    let error = client_with_retry(&server, bearer("t"), NO_RETRY)
        .table_location()
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("HTTP 503"), "{error}");
    assert!(error.contains("down for maintenance"), "{error}");
}

/// The policy gets the number of retries so far, so its delays can grow. Here
/// the delay before the third retry is longer than the time for all attempts.
#[tokio::test]
async fn the_delay_depends_on_the_number_of_retries() {
    let server = MockServer::start().await;
    Mock::given(path(format!("{TABLE_PATH}/metadata")))
        .respond_with(ResponseTemplate::new(503))
        .expect(3)
        .mount(&server)
        .await;

    let growing = RetryPolicy {
        delay: |retries| match retries {
            0 | 1 => Duration::from_micros(100),
            _ => 2 * retry().timeout,
        },
        ..retry()
    };
    let error = client_with_retry(&server, bearer("t"), growing)
        .table_location()
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("HTTP 503"), "{error}");
}

/// An error answer can be a long HTML page. The message quotes its start on
/// one line.
#[tokio::test]
async fn a_long_error_answer_is_cut() {
    let server = MockServer::start().await;
    let page = format!(
        "<html>\n  <body>{}</body>\n</html>",
        "x".repeat(4 * MAX_ERROR_BODY_LEN)
    );
    Mock::given(path(format!("{TABLE_PATH}/metadata")))
        .respond_with(ResponseTemplate::new(403).set_body_string(page))
        .mount(&server)
        .await;

    let error = client(&server, bearer("t"))
        .table_location()
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("HTTP 403 Forbidden: <html> <body>xxx"),
        "{error}"
    );
    assert!(error.ends_with("x..."), "{error}");
    assert!(error.len() < 2 * MAX_ERROR_BODY_LEN, "{error}");
}

/// Binds a port of this host that refuses connections as long as the socket lives.
fn refusing_port() -> (TcpSocket, u16) {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let port = socket.local_addr().unwrap().port();
    (socket, port)
}

/// A URL can hold credentials in its userinfo and in its query string. An
/// error names the server and the token endpoint without them.
#[tokio::test]
async fn an_error_names_a_url_without_its_credentials() {
    let (_socket, port) = refusing_port();
    let endpoint = format!("http://user:password-1@127.0.0.1:{port}/prefix/?sig=signature-1");

    let client = SharingClient::with_http_client(
        &config(&endpoint, bearer("t")),
        Client::builder(),
        NO_RETRY,
    )
    .unwrap();
    let error = format!("{:#}", client.table_location().await.unwrap_err());
    assert!(
        error.contains(&format!(
            "on server 'http://127.0.0.1:{port}/prefix/' failed"
        )),
        "{error}"
    );
    let shown = format!("{error} {client:?}");
    assert!(!shown.contains("password-1"), "{shown}");
    assert!(!shown.contains("signature-1"), "{shown}");

    let pki = TestPki::generate();
    let auth = DeltaSharingAuth::ClientCertificate {
        token_endpoint: format!("http://user:password-2@127.0.0.1:{port}/token?sig=signature-2")
            .parse()
            .unwrap(),
        client_id: "client-1".to_string(),
        client_pem: pki.client_cert_pem.clone(),
        client_key: pki.client_key_pem.clone(),
    };
    let client =
        SharingClient::with_http_client(&config(&endpoint, auth), Client::builder(), NO_RETRY)
            .unwrap();
    let error = format!("{:#}", client.table_location().await.unwrap_err());
    assert!(
        error.contains(&format!(
            "request to the token endpoint 'http://127.0.0.1:{port}/token' failed"
        )),
        "{error}"
    );
    assert!(!error.contains("password-2"), "{error}");
    assert!(!error.contains("signature-2"), "{error}");
}

/// Starts a server that closes its first `failures` connections without an
/// answer, and answers each later request with `body`.
///
/// # Returns
///
/// The URL of the server.
async fn start_unreliable_server(failures: usize, body: String) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        for connection in 0.. {
            let (mut socket, _) = listener.accept().await.unwrap();
            if connection < failures {
                continue;
            }
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                let mut chunk = [0; 1024];
                let read = socket.read(&mut chunk).await.unwrap();
                assert!(read > 0, "the client closed the connection");
                request.extend_from_slice(&chunk[..read]);
            }
            let answer = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(answer.as_bytes()).await.unwrap();
        }
    });
    uri
}

#[tokio::test]
async fn a_request_that_gets_no_answer_is_tried_again() {
    let body = metadata("s3://bucket/table", json!(["dir"]));
    let uri = start_unreliable_server(FAILURES as usize, body).await;
    let client =
        SharingClient::with_http_client(&config(&uri, bearer("t")), Client::builder(), retry())
            .unwrap();

    let location = client.table_location().await.unwrap();
    assert_eq!(location.name, "s3://bucket/table");
}

fn aws_credentials(expiration_time: i64) -> serde_json::Value {
    json!({
        "location": "s3://bucket/table",
        "awsTempCredentials": {
            "accessKeyId": "key-id",
            "secretAccessKey": "secret-key",
            "sessionToken": "session-token",
        },
        "expirationTime": expiration_time,
    })
}

fn aws_provider(server: &MockServer) -> Arc<SharingCredentialProvider<AwsCredential>> {
    SharingCredentialProvider::new(
        Arc::new(client(server, bearer("t"))),
        "s3://bucket/table".to_string(),
        TemporaryCredentials::into_aws,
    )
}

#[tokio::test]
async fn credentials_are_kept_while_they_are_valid() {
    let server = MockServer::start().await;
    let credentials = aws_credentials(VALID);
    mount_credentials(&server, "s3://bucket/table", credentials, 1).await;

    let provider = aws_provider(&server);
    for _ in 0..3 {
        let credential = provider.get_credential().await.unwrap();
        assert_eq!(credential.key_id, "key-id");
        assert_eq!(credential.secret_key, "secret-key");
        assert_eq!(credential.token.as_deref(), Some("session-token"));
    }
}

#[tokio::test]
async fn expired_credentials_are_replaced() {
    let server = MockServer::start().await;
    let credentials = aws_credentials(EXPIRED);
    mount_credentials(&server, "s3://bucket/table", credentials, 2).await;

    let provider = aws_provider(&server);
    provider.get_credential().await.unwrap();
    provider.get_credential().await.unwrap();
}

/// The connector does not know when these credentials expire, so it must not
/// keep them forever.
#[tokio::test]
async fn credentials_without_an_expiration_time_get_the_default_lifetime() {
    let server = MockServer::start().await;
    let mut credentials = aws_credentials(0);
    credentials
        .as_object_mut()
        .unwrap()
        .remove("expirationTime");
    let temporary: TemporaryCredentials = serde_json::from_value(credentials.clone()).unwrap();
    assert_eq!(temporary.lifetime(), DEFAULT_CREDENTIAL_LIFETIME);
    mount_credentials(&server, "s3://bucket/table", credentials, 1).await;

    let provider = aws_provider(&server);
    provider.get_credential().await.unwrap();
    let credential = provider.credential.lock().await;
    assert!(credential.as_ref().unwrap().replace_at.is_some());
}

#[tokio::test]
async fn credentials_of_another_cloud_are_refused() {
    let server = MockServer::start().await;
    let credentials = json!({"gcpOauthToken": {"oauthToken": "token"}});
    mount_credentials(&server, "s3://bucket/table", credentials, 1).await;

    let error = aws_provider(&server)
        .get_credential()
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("no AWS credentials"), "{error}");
}

/// The answer of the mock object store to a read of an object with the
/// contents `body`, with the headers that the object store clients require.
fn object(body: &str) -> ResponseTemplate {
    ResponseTemplate::new(200)
        .insert_header("last-modified", "Tue, 01 Jan 2030 00:00:00 GMT")
        .insert_header("etag", "\"1\"")
        .set_body_string(body)
}

/// Opens the store of a table at `location` on the mock server, which is also
/// the endpoint of the object store.
async fn open_store(
    server: &MockServer,
    location: &str,
    storage_options: &[(&str, &str)],
) -> AnyResult<SharedTableStorage> {
    mount_metadata(server, "t", location).await;
    let options: HashMap<String, String> = storage_options
        .iter()
        .map(|(key, value)| (key.to_string(), value.replace("{server}", &server.uri())))
        .collect();
    let storage = open_storage(
        Arc::new(client(server, bearer("t"))),
        &options,
        IORuntime::RT(tokio::runtime::Handle::current()),
    )
    .await?;
    assert_eq!(storage.location.as_str(), format!("{location}/"));
    Ok(storage)
}

/// Reads `probe.txt` from the table directory of `storage`.
async fn read_probe_file(storage: &SharedTableStorage) -> AnyResult<String> {
    let bytes = storage
        .store
        .get(&Path::from("table/probe.txt"))
        .await?
        .bytes()
        .await?;
    Ok(String::from_utf8(bytes.to_vec())?)
}

/// Opens the store of a table at `location` with [`open_store`], and reads
/// `probe.txt` from the table directory.
async fn read_probe(
    server: &MockServer,
    location: &str,
    storage_options: &[(&str, &str)],
) -> AnyResult<String> {
    read_probe_file(&open_store(server, location, storage_options).await?).await
}

/// The object store answers only a request that carries the credential of
/// the sharing server.
#[tokio::test]
async fn an_s3_store_uses_the_credentials_of_the_server() {
    for location in ["s3://bucket/table", "s3a://bucket/table"] {
        let server = MockServer::start().await;
        let credentials = aws_credentials(VALID);
        mount_credentials(&server, location, credentials, 1).await;
        mount_s3_probe(&server, "session-token", "from s3").await;

        let content = read_probe(&server, location, &S3_OPTIONS).await;
        assert_eq!(content.unwrap(), "from s3", "{location}");
    }
}

/// Makes the mock object store answer a read of `probe.txt` that is signed
/// with the session token `session_token` with `body`.
async fn mount_s3_probe(server: &MockServer, session_token: &str, body: &str) {
    Mock::given(method("GET"))
        .and(path("/bucket/table/probe.txt"))
        .and(header("x-amz-security-token", session_token))
        .respond_with(object(body))
        .mount(server)
        .await;
}

/// The sharing server answers neither the first requests for the location
/// nor the first requests for the credentials.
#[tokio::test]
async fn an_outage_of_the_server_at_start_is_tolerated() {
    let server = MockServer::start().await;
    for resource in ["metadata", "temporary-table-credentials"] {
        Mock::given(path(format!("{TABLE_PATH}/{resource}")))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(FAILURES)
            .expect(FAILURES)
            .mount(&server)
            .await;
    }
    let credentials = aws_credentials(VALID);
    mount_credentials(&server, "s3://bucket/table", credentials, 1).await;
    mount_s3_probe(&server, "session-token", "from s3").await;

    let content = read_probe(&server, "s3://bucket/table", &S3_OPTIONS).await;
    assert_eq!(content.unwrap(), "from s3");
}

/// A store asks for its credential before each request. Thus, a store that
/// is open, as it is while the connector follows a table, gets the
/// credentials that replace expired ones.
#[tokio::test]
async fn an_open_store_uses_replaced_credentials() {
    let server = MockServer::start().await;
    // The first credentials have expired when the store sends its second
    // request.
    for (session_token, expiration_time) in [("first", EXPIRED), ("second", VALID)] {
        let mut credentials = aws_credentials(expiration_time);
        credentials["awsTempCredentials"]["sessionToken"] = json!(session_token);
        Mock::given(path(format!("{TABLE_PATH}/temporary-table-credentials")))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"credentials": credentials})),
            )
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        mount_s3_probe(&server, session_token, session_token).await;
    }

    let storage = open_store(&server, "s3://bucket/table", &S3_OPTIONS)
        .await
        .unwrap();
    assert_eq!(read_probe_file(&storage).await.unwrap(), "first");
    assert_eq!(read_probe_file(&storage).await.unwrap(), "second");
}

#[test]
fn an_s3_table_needs_a_region() {
    let no_env = Vec::<String>::new;
    let env = |names: &[&str]| {
        names
            .iter()
            .map(|name| name.to_string())
            .collect::<Vec<_>>()
    };
    let options = |key: &str| HashMap::from([(key.to_string(), "us-west-1".to_string())]);

    assert!(!s3_region_is_set(&HashMap::new(), no_env()));
    assert!(!s3_region_is_set(&options("aws_endpoint"), no_env()));
    assert!(s3_region_is_set(&options("aws_region"), no_env()));
    assert!(s3_region_is_set(&options("AWS_REGION"), no_env()));
    assert!(s3_region_is_set(&options("region"), no_env()));
    assert!(s3_region_is_set(&options("default_region"), no_env()));
    assert!(s3_region_is_set(
        &HashMap::new(),
        env(&["HOME", "AWS_DEFAULT_REGION"])
    ));
    assert!(!s3_region_is_set(
        &HashMap::new(),
        env(&["HOME", "AWS_ENDPOINT"])
    ));
}

#[tokio::test]
async fn an_azure_store_uses_the_sas_token_of_the_server() {
    for location in [
        "abfss://container@account.dfs.core.windows.net/table",
        "abfs://container@account.dfs.core.windows.net/table",
    ] {
        let server = MockServer::start().await;
        let credentials = json!({
            "location": location,
            "azureUserDelegationSas": {"sasToken": "sv=2024-01-01&sr=d&sig=signature%2Bvalue"},
            "expirationTime": VALID,
        });
        mount_credentials(&server, location, credentials, 1).await;
        Mock::given(method("GET"))
            .and(path_regex("/container/table/probe.txt$"))
            .and(query_param("sig", "signature+value"))
            .and(query_param("sr", "d"))
            .respond_with(object("from azure"))
            .mount(&server)
            .await;

        let options = [
            ("azure_storage_endpoint", "{server}"),
            ("azure_allow_http", "true"),
        ];
        let content = read_probe(&server, location, &options).await;
        assert_eq!(content.unwrap(), "from azure", "{location}");
    }
}

#[tokio::test]
async fn a_gcs_store_uses_the_oauth_token_of_the_server() {
    let server = MockServer::start().await;
    let credentials = json!({
        "location": "gs://bucket/table",
        "gcpOauthToken": {"oauthToken": "oauth-token"},
        "expirationTime": VALID,
    });
    mount_credentials(&server, "gs://bucket/table", credentials, 1).await;
    Mock::given(method("GET"))
        .and(path_regex("/bucket/table%2Fprobe%2Etxt$"))
        .and(header("authorization", "Bearer oauth-token"))
        .respond_with(object("from gcs"))
        .mount(&server)
        .await;

    let options = [("google_base_url", "{server}"), ("allow_http", "true")];
    let content = read_probe(&server, "gs://bucket/table", &options).await;
    assert_eq!(content.unwrap(), "from gcs");
}

/// A location in the local file system is refused, and the connector does
/// not create its directory.
#[tokio::test]
async fn a_location_outside_the_three_clouds_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let local = dir.path().join("table");
    let locations = [
        format!("file://{}", local.display()),
        local.display().to_string(),
        "relative/table".to_string(),
        "memory:///table".to_string(),
        "https://account.blob.core.windows.net/container/table".to_string(),
    ];
    for location in locations {
        let server = MockServer::start().await;
        mount_metadata(&server, "t", &location).await;
        let error = client(&server, bearer("t"))
            .table_location()
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("the storage location '{location}'"))
                && error.contains("is not supported"),
            "{error}"
        );
    }
    assert!(!local.exists());
    assert!(!std::path::Path::new("relative/table").exists());
}

/// What the TLS test server accepts and counts.
struct TlsServerState {
    /// The sharing endpoint accepts only this access token.
    accepted_token: String,
    token_requests: AtomicUsize,
}

/// The token endpoint: the Nth client credentials request of `client-1` gets
/// the access token `token-N`.
async fn token_endpoint(
    form: web::Form<HashMap<String, String>>,
    state: web::Data<TlsServerState>,
) -> HttpResponse {
    if form.get("grant_type").map(String::as_str) != Some("client_credentials")
        || form.get("client_id").map(String::as_str) != Some("client-1")
    {
        return HttpResponse::BadRequest().json(json!({"error": "invalid_request"}));
    }
    let n = state.token_requests.fetch_add(1, Ordering::SeqCst) + 1;
    HttpResponse::Ok().json(json!({
        "access_token": format!("token-{n}"),
        "token_type": "Bearer",
        "expires_in": 3600,
    }))
}

async fn metadata_endpoint(request: HttpRequest, state: web::Data<TlsServerState>) -> HttpResponse {
    let authorization = request
        .headers()
        .get("authorization")
        .and_then(|value| value.to_str().ok());
    if authorization != Some(format!("Bearer {}", state.accepted_token).as_str()) {
        return HttpResponse::Unauthorized().finish();
    }
    HttpResponse::Ok().body(metadata("s3://bucket/table", json!(["dir"])))
}

/// Starts a server that requires a client certificate of `pki`, with the
/// token endpoint at `/token` and the sharing endpoint at `/`.
fn start_tls_server(
    pki: &TestPki,
    accepted_token: &str,
) -> (u16, web::Data<TlsServerState>, ServerHandle) {
    let state = web::Data::new(TlsServerState {
        accepted_token: accepted_token.to_string(),
        token_requests: AtomicUsize::new(0),
    });
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let app_state = state.clone();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(app_state.clone())
            .route("/token", web::post().to(token_endpoint))
            .route(
                "/shares/share/schemas/schema/tables/table/metadata",
                web::get().to(metadata_endpoint),
            )
    })
    .workers(1)
    .listen_rustls_0_23(listener, (*pki.server_config(true)).clone())
    .unwrap()
    .run();
    let handle = server.handle();
    actix_web::rt::spawn(server);
    (port, state, handle)
}

/// A client for the TLS server on `port` that trusts the CA of `server_pki`
/// and presents the client certificate of `client_pki`.
fn certificate_client(
    port: u16,
    server_pki: &TestPki,
    client_pki: &TestPki,
    retry: RetryPolicy,
) -> SharingClient {
    let auth = DeltaSharingAuth::ClientCertificate {
        token_endpoint: format!("https://localhost:{port}/token").parse().unwrap(),
        client_id: "client-1".to_string(),
        client_pem: client_pki.client_cert_pem.clone(),
        client_key: client_pki.client_key_pem.clone(),
    };
    let root = reqwest::Certificate::from_pem(server_pki.ca_pem.as_bytes()).unwrap();
    SharingClient::with_http_client(
        &config(&format!("https://localhost:{port}"), auth),
        Client::builder().add_root_certificate(root),
        retry,
    )
    .unwrap()
}

#[actix_web::test]
async fn an_access_token_is_obtained_with_the_client_certificate() {
    let pki = TestPki::generate();
    let (port, state, server) = start_tls_server(&pki, "token-1");
    let client = certificate_client(port, &pki, &pki, retry());

    // The second request uses the same access token.
    for _ in 0..2 {
        let location = client.table_location().await.unwrap();
        assert_eq!(location.name, "s3://bucket/table");
        assert_eq!(location.url.as_str(), "s3://bucket/table/");
    }
    assert_eq!(state.token_requests.load(Ordering::SeqCst), 1);
    server.stop(false).await;
}

#[actix_web::test]
async fn a_refused_access_token_is_renewed_one_time() {
    let pki = TestPki::generate();

    // The server refuses the first access token and accepts the second.
    let (port, state, server) = start_tls_server(&pki, "token-2");
    let client = certificate_client(port, &pki, &pki, retry());
    client.table_location().await.unwrap();
    assert_eq!(state.token_requests.load(Ordering::SeqCst), 2);
    server.stop(false).await;

    // The server refuses each access token.
    let (port, state, server) = start_tls_server(&pki, "no-such-token");
    let client = certificate_client(port, &pki, &pki, retry());
    let error = client.table_location().await.unwrap_err().to_string();
    assert!(error.contains("HTTP 401"), "{error}");
    assert_eq!(state.token_requests.load(Ordering::SeqCst), 2);
    server.stop(false).await;
}

#[actix_web::test]
async fn a_certificate_of_another_ca_gets_no_access_token() {
    let pki = TestPki::generate();
    let other_pki = TestPki::generate();
    let (port, state, server) = start_tls_server(&pki, "token-1");

    let error = certificate_client(port, &pki, &other_pki, NO_RETRY)
        .table_location()
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(&format!(
            "request to the token endpoint 'https://localhost:{port}/token' failed"
        )),
        "{error}"
    );
    assert_eq!(state.token_requests.load(Ordering::SeqCst), 0);
    server.stop(false).await;
}

#[test]
fn a_client_certificate_must_be_pem() {
    let auth = DeltaSharingAuth::ClientCertificate {
        token_endpoint: "https://localhost/token".parse().unwrap(),
        client_id: "client-1".to_string(),
        client_pem: "not a certificate".to_string(),
        client_key: "not a key".to_string(),
    };
    let error = SharingClient::new(&config("https://localhost", auth))
        .unwrap_err()
        .to_string();
    assert!(error.contains("'delta_sharing_client_pem'"), "{error}");
}
