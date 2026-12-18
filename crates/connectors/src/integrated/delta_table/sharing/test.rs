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
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use wiremock::matchers::{body_json, header, header_exists, method, path, path_regex, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// The REST path of the table `share.schema.table` under the endpoint path
/// `/prefix`.
const TABLE_PATH: &str = "/prefix/shares/share/schemas/schema/tables/table";

const RETRY_DELAY: Duration = Duration::from_millis(1);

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
    SharingClient::with_http_client(
        &config(&format!("{}/prefix/", server.uri()), auth),
        Client::builder(),
        RETRY_DELAY,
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

fn millis_from_now(millis: i64) -> i64 {
    Utc::now().timestamp_millis() + millis
}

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
    assert!(Cached::new((), Some(Duration::from_secs(3600))).is_usable());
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
        .up_to_n_times(2)
        .expect(2)
        .mount(&server)
        .await;
    mount_metadata(&server, "t", "s3://bucket/table").await;

    let location = client(&server, bearer("t")).table_location().await.unwrap();
    assert_eq!(location.name, "s3://bucket/table");
    assert_eq!(location.url.as_str(), "s3://bucket/table/");
}

#[tokio::test]
async fn a_server_that_stays_down_is_an_error() {
    let server = MockServer::start().await;
    Mock::given(path(format!("{TABLE_PATH}/metadata")))
        .respond_with(ResponseTemplate::new(503).set_body_string("down for maintenance"))
        .expect(u64::from(MAX_RETRIES) + 1)
        .mount(&server)
        .await;

    let error = client(&server, bearer("t"))
        .table_location()
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("HTTP 503"), "{error}");
    assert!(error.contains("down for maintenance"), "{error}");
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
    let credentials = aws_credentials(millis_from_now(3_600_000));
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
    let credentials = aws_credentials(millis_from_now(-1000));
    mount_credentials(&server, "s3://bucket/table", credentials, 2).await;

    let provider = aws_provider(&server);
    provider.get_credential().await.unwrap();
    provider.get_credential().await.unwrap();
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
/// the endpoint of the object store, and reads `probe.txt` from the table
/// directory.
async fn read_probe(
    server: &MockServer,
    location: &str,
    storage_options: &[(&str, &str)],
) -> AnyResult<String> {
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

    let bytes = storage
        .store
        .get(&Path::from("table/probe.txt"))
        .await?
        .bytes()
        .await?;
    Ok(String::from_utf8(bytes.to_vec())?)
}

/// The object store answers only a request that carries the credential of
/// the sharing server.
#[tokio::test]
async fn an_s3_store_uses_the_credentials_of_the_server() {
    let server = MockServer::start().await;
    let credentials = aws_credentials(millis_from_now(3_600_000));
    mount_credentials(&server, "s3://bucket/table", credentials, 1).await;
    Mock::given(method("GET"))
        .and(path("/bucket/table/probe.txt"))
        .and(header("x-amz-security-token", "session-token"))
        .respond_with(object("from s3"))
        .mount(&server)
        .await;

    let options = [
        ("aws_region", "us-west-1"),
        ("aws_endpoint", "{server}"),
        ("aws_allow_http", "true"),
    ];
    let content = read_probe(&server, "s3://bucket/table", &options).await;
    assert_eq!(content.unwrap(), "from s3");
}

#[test]
fn an_s3_table_needs_a_region() {
    let no_env = |_: &str| None;
    let options = |key: &str| HashMap::from([(key.to_string(), "us-west-1".to_string())]);

    assert!(!s3_region_is_set(&HashMap::new(), no_env));
    assert!(!s3_region_is_set(&options("aws_endpoint"), no_env));
    assert!(s3_region_is_set(&options("aws_region"), no_env));
    assert!(s3_region_is_set(&options("AWS_REGION"), no_env));
    assert!(s3_region_is_set(&options("region"), no_env));
    assert!(s3_region_is_set(&HashMap::new(), |name| {
        (name == "AWS_DEFAULT_REGION").then(|| "us-west-1".to_string())
    }));
}

#[tokio::test]
async fn an_azure_store_uses_the_sas_token_of_the_server() {
    let server = MockServer::start().await;
    let location = "abfss://container@account.dfs.core.windows.net/table";
    let credentials = json!({
        "location": location,
        "azureUserDelegationSas": {"sasToken": "sv=2024-01-01&sr=d&sig=signature%2Bvalue"},
        "expirationTime": millis_from_now(3_600_000),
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
    assert_eq!(content.unwrap(), "from azure");
}

#[tokio::test]
async fn a_gcs_store_uses_the_oauth_token_of_the_server() {
    let server = MockServer::start().await;
    let credentials = json!({
        "location": "gs://bucket/table",
        "gcpOauthToken": {"oauthToken": "oauth-token"},
        "expirationTime": millis_from_now(3_600_000),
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
fn certificate_client(port: u16, server_pki: &TestPki, client_pki: &TestPki) -> SharingClient {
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
        RETRY_DELAY,
    )
    .unwrap()
}

#[actix_web::test]
async fn an_access_token_is_obtained_with_the_client_certificate() {
    let pki = TestPki::generate();
    let (port, state, server) = start_tls_server(&pki, "token-1");
    let client = certificate_client(port, &pki, &pki);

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
    let client = certificate_client(port, &pki, &pki);
    client.table_location().await.unwrap();
    assert_eq!(state.token_requests.load(Ordering::SeqCst), 2);
    server.stop(false).await;

    // The server refuses each access token.
    let (port, state, server) = start_tls_server(&pki, "no-such-token");
    let client = certificate_client(port, &pki, &pki);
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

    let error = certificate_client(port, &pki, &other_pki)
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
