//! A TCP proxy in front of a real `nats-server` that injects JetStream faults.
//!
//! The proxy understands just enough of the NATS client protocol to see each
//! JetStream API request and each reply. Everything it does not change goes
//! through unmodified, so the server still owns streams and consumers.
//!
//! Some faults are hard to get from a single real server on demand: a reader
//! that fails right after a successful consumer create, a create whose reply
//! is lost, or a create that the server applies after a later delete (as a
//! JetStream meta-leader change can do). The proxy makes them deterministic.
//! It also counts the requests, so a test can wait for one instead of sleeping,
//! and it keeps its address while the server behind it is replaced.

use anyhow::Result as AnyResult;
use feldera_adapterlib::test::wait;
use std::{
    collections::{HashMap, HashSet},
    io,
    sync::Arc,
};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{
        TcpListener, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    runtime::Runtime,
    sync::{Mutex, watch},
    task::JoinHandle,
};

/// Faults the proxy injects. Counts are 1-based and global across all client
/// connections, because the connector opens a new connection on every retry.
#[derive(Clone, Debug, Default)]
pub struct ProxyFaults {
    /// Accepts connections but says nothing on them. The proxy closes them
    /// when the fault ends.
    pub silent: bool,
    /// Holds stream info requests until the fault ends.
    pub hold_stream_infos: bool,
    /// Answers the next stream info requests, up to this number, with `503 No
    /// Responders`, as a cluster without a JetStream leader does.
    pub reject_stream_infos: usize,
    /// Answers every pull request with a `400 Bad Request` status, so every
    /// reader fails right after its consumer was created.
    pub fail_pulls: bool,
    /// Answers only the nth pull request with a `400 Bad Request` status, so
    /// a reader fails after the messages of its earlier pulls.
    pub fail_pull: Option<usize>,
    /// Answers the first pull request with a `409 Consumer Deleted` status,
    /// so the client library recreates the consumer.
    pub consumer_deleted_on_first_pull: bool,
    /// Answers the nth consumer create with `503 No Responders`, although the
    /// server gets the create.
    pub lose_create_reply: Option<usize>,
    /// Holds the nth consumer create until a delete of the same consumer, or
    /// a listing of the stream's consumers, has reached the server, then
    /// forwards the create.
    pub hold_create_until_delete: Option<usize>,
    /// Holds consumer deletes until the fault ends.
    pub hold_deletes: bool,
}

/// What the proxy has received since it started.
#[derive(Clone, Copy, Debug, Default)]
struct ProxyCounts {
    connections: usize,
    stream_infos: usize,
    creates: usize,
    pulls: usize,
}

/// State shared by all connections of one proxy.
#[derive(Default)]
struct ProxyState {
    /// The address of the server, or `None` to close each new connection.
    upstream: Option<String>,
    faults: ProxyFaults,
    counts: ProxyCounts,
    /// Reply subjects whose server message must not reach the client.
    dropped_replies: HashSet<String>,
    /// The held create: consumer name and raw frame.
    held_create: Option<(String, Vec<u8>)>,
    /// Number of requests that `hold_stream_infos` and `hold_deletes` hold now.
    held_requests: usize,
}

type SharedState = Arc<watch::Sender<ProxyState>>;

pub struct JetStreamProxy {
    url: String,
    state: SharedState,
    accept_task: JoinHandle<()>,
}

impl JetStreamProxy {
    /// Starts a proxy on a random local port. It closes each connection until
    /// [`Self::set_upstream`] names a server.
    pub fn start(rt: &Runtime) -> AnyResult<Self> {
        let listener = rt.block_on(TcpListener::bind("127.0.0.1:0"))?;
        let url = format!("nats://{}", listener.local_addr()?);
        let state = SharedState::default();
        let accept_state = state.clone();
        let accept_task = rt.spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                accept_state.send_modify(|state| state.counts.connections += 1);
                tokio::spawn(proxy_connection(client, accept_state.clone()));
            }
        });
        Ok(Self {
            url,
            state,
            accept_task,
        })
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    /// Forwards new connections to the server at `upstream_url`, or closes
    /// them if it is `None`.
    pub fn set_upstream(&self, upstream_url: Option<&str>) {
        let upstream =
            upstream_url.map(|url| url.strip_prefix("nats://").unwrap_or(url).to_string());
        self.state.send_modify(|state| state.upstream = upstream);
    }

    /// Replaces the faults, which releases what the previous ones held.
    pub fn set_faults(&self, faults: ProxyFaults) {
        self.state.send_modify(|state| state.faults = faults);
    }

    /// Waits until a client has connected.
    pub fn wait_for_connection(&self) -> AnyResult<()> {
        self.wait_until("a connection", |state| state.counts.connections > 0)
    }

    /// Waits until `count` more stream info requests have arrived.
    pub fn wait_for_stream_infos(&self, count: usize) -> AnyResult<()> {
        let expected = self.state.borrow().counts.stream_infos + count;
        self.wait_until("stream info requests", |state| {
            state.counts.stream_infos >= expected
        })
    }

    /// Waits until the proxy holds a request.
    pub fn wait_for_held_request(&self) -> AnyResult<()> {
        self.wait_until("a request to hold", |state| {
            state.held_requests > 0 || state.held_create.is_some()
        })
    }

    fn wait_until(&self, what: &str, condition: impl Fn(&ProxyState) -> bool) -> AnyResult<()> {
        wait(&format!("{what} at the proxy"), || {
            condition(&self.state.borrow())
        })
        .map_err(Into::into)
    }
}

impl Drop for JetStreamProxy {
    fn drop(&mut self) {
        self.set_faults(ProxyFaults::default());
        self.accept_task.abort();
    }
}

/// One protocol frame: the control line without its CRLF, plus the payload
/// with its trailing CRLF for operations that carry one.
struct Frame {
    line: String,
    payload: Vec<u8>,
}

impl Frame {
    fn args(&self) -> Vec<&str> {
        self.line.split_whitespace().collect()
    }

    fn op(&self) -> String {
        self.args()
            .first()
            .map(|op| op.to_ascii_uppercase())
            .unwrap_or_default()
    }

    fn bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.line.len() + 2 + self.payload.len());
        bytes.extend_from_slice(self.line.as_bytes());
        bytes.extend_from_slice(b"\r\n");
        bytes.extend_from_slice(&self.payload);
        bytes
    }
}

async fn read_frame<R: AsyncBufRead + Unpin>(reader: &mut R) -> io::Result<Option<Frame>> {
    let mut raw = Vec::new();
    if reader.read_until(b'\n', &mut raw).await? == 0 {
        return Ok(None);
    }
    let line = String::from_utf8_lossy(&raw)
        .trim_end_matches(['\r', '\n'])
        .to_string();
    let mut frame = Frame {
        line,
        payload: Vec::new(),
    };
    if matches!(frame.op().as_str(), "PUB" | "HPUB" | "MSG" | "HMSG") {
        // The last argument is the total payload size (headers included).
        let size: usize = frame
            .args()
            .last()
            .and_then(|size| size.parse().ok())
            .ok_or_else(|| io::Error::other(format!("bad frame: {}", frame.line)))?;
        frame.payload = vec![0; size + 2];
        reader.read_exact(&mut frame.payload).await?;
    }
    Ok(Some(frame))
}

/// A JetStream API request, as far as the faults tell them apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ApiRequest<'a> {
    StreamInfo,
    /// Lists the names of a stream's consumers.
    ConsumerNames,
    /// Creates the named consumer.
    Create(&'a str),
    /// Deletes the named consumer.
    Delete(&'a str),
    /// Asks a consumer for messages.
    Pull,
    Other,
}

impl<'a> ApiRequest<'a> {
    fn parse(subject: &'a str) -> Self {
        let tokens: Vec<&str> = subject.split('.').collect();
        match tokens[..] {
            ["$JS", "API", "STREAM", "INFO", _, ..] => Self::StreamInfo,
            ["$JS", "API", "CONSUMER", "NAMES", _, ..] => Self::ConsumerNames,
            ["$JS", "API", "CONSUMER", "CREATE", _, name, ..] => Self::Create(name),
            ["$JS", "API", "CONSUMER", "DELETE", _, name, ..] => Self::Delete(name),
            ["$JS", "API", "CONSUMER", "MSG", "NEXT", _, _, ..] => Self::Pull,
            _ => Self::Other,
        }
    }

    fn count(self, counts: &mut ProxyCounts) {
        match self {
            Self::StreamInfo => counts.stream_infos += 1,
            Self::Create(_) => counts.creates += 1,
            Self::Pull => counts.pulls += 1,
            Self::ConsumerNames | Self::Delete(_) | Self::Other => (),
        }
    }

    fn is_held(self, faults: &ProxyFaults) -> bool {
        match self {
            Self::StreamInfo => faults.hold_stream_infos,
            Self::Delete(_) => faults.hold_deletes,
            _ => false,
        }
    }
}

/// What the proxy does with one request.
#[derive(Default)]
struct Outcome {
    /// Frames for the server.
    to_server: Vec<Vec<u8>>,
    /// The status that answers the client in place of the server.
    status: Option<&'static str>,
}

impl ProxyState {
    /// Applies the faults to `request`, whose raw frame is `frame`. `number`
    /// is its 1-based number among the requests of its kind.
    fn handle(
        &mut self,
        request: ApiRequest,
        number: ProxyCounts,
        frame: Vec<u8>,
        reply: Option<&str>,
    ) -> Outcome {
        let faults = &mut self.faults;
        match request {
            ApiRequest::StreamInfo if faults.reject_stream_infos > 0 => {
                faults.reject_stream_infos -= 1;
                Outcome {
                    status: Some("503 No Responders"),
                    ..Default::default()
                }
            }
            ApiRequest::Pull if faults.fail_pulls || faults.fail_pull == Some(number.pulls) => {
                Outcome {
                    status: Some("400 Bad Request"),
                    ..Default::default()
                }
            }
            ApiRequest::Pull if faults.consumer_deleted_on_first_pull && number.pulls == 1 => {
                Outcome {
                    status: Some("409 Consumer Deleted"),
                    ..Default::default()
                }
            }
            ApiRequest::Create(name) => {
                let is_reply_lost = faults.lose_create_reply == Some(number.creates);
                if is_reply_lost {
                    self.dropped_replies.extend(reply.map(str::to_string));
                }
                let is_held = faults.hold_create_until_delete == Some(number.creates);
                let to_server = if is_held {
                    self.held_create = Some((name.to_string(), frame));
                    Vec::new()
                } else {
                    vec![frame]
                };
                Outcome {
                    to_server,
                    status: is_reply_lost.then_some("503 No Responders"),
                }
            }
            // The connector lists the stream's consumers before it deletes
            // them; a held create landing right after that listing is the
            // reordering the hold stands for.
            ApiRequest::Delete(_) | ApiRequest::ConsumerNames => {
                let released = self.held_create.take_if(|(held, _)| match request {
                    ApiRequest::Delete(name) => held == name,
                    _ => true,
                });
                Outcome {
                    to_server: std::iter::once(frame)
                        .chain(released.map(|(_, create)| create))
                        .collect(),
                    status: None,
                }
            }
            _ => Outcome {
                to_server: vec![frame],
                status: None,
            },
        }
    }
}

/// A status-only message for subscription `sid` on `subject`.
fn status_message(subject: &str, sid: &str, status: &str) -> Vec<u8> {
    let headers = format!("NATS/1.0 {status}\r\n\r\n");
    format!(
        "HMSG {subject} {sid} {} {}\r\n{headers}\r\n",
        headers.len(),
        headers.len()
    )
    .into_bytes()
}

/// The id of the subscription that receives messages on `subject`: one on the
/// subject itself, or one on all subjects next to it.
fn subscription_id<'a>(sids: &'a HashMap<String, String>, subject: &str) -> Option<&'a str> {
    let wildcard = || {
        let (prefix, _) = subject.rsplit_once('.')?;
        sids.get(&format!("{prefix}.*"))
    };
    sids.get(subject).or_else(wildcard).map(String::as_str)
}

/// Serves one client until the client or the server closes the connection.
async fn proxy_connection(client: TcpStream, state: SharedState) {
    if state.borrow().faults.silent {
        let _ = state
            .subscribe()
            .wait_for(|state| !state.faults.silent)
            .await;
        return;
    }
    let Some(upstream) = state.borrow().upstream.clone() else {
        return;
    };
    let Ok(server) = TcpStream::connect(upstream).await else {
        return;
    };
    let (client_read, client_write) = client.into_split();
    let (server_read, mut server_write) = server.into_split();
    let client_write = Mutex::new(client_write);
    let requests = async {
        let _ = forward_requests(client_read, &mut server_write, &client_write, &state).await;
        // The server answers what it has received, and then closes the
        // connection, which ends the replies.
        let _ = server_write.shutdown().await;
        std::future::pending::<()>().await
    };
    tokio::select! {
        _ = requests => (),
        _ = forward_replies(server_read, &client_write, &state) => (),
    }
}

/// Forwards everything the server sends except dropped replies.
async fn forward_replies(
    server_read: OwnedReadHalf,
    client_write: &Mutex<OwnedWriteHalf>,
    state: &SharedState,
) -> io::Result<()> {
    let mut reader = BufReader::new(server_read);
    while let Some(frame) = read_frame(&mut reader).await? {
        let is_dropped = matches!(frame.op().as_str(), "MSG" | "HMSG") && {
            let subject = frame.args()[1];
            state.send_if_modified(|state| state.dropped_replies.remove(subject))
        };
        if !is_dropped {
            client_write.lock().await.write_all(&frame.bytes()).await?;
        }
    }
    Ok(())
}

/// Forwards what the client sends, with the faults applied to its JetStream
/// API requests.
async fn forward_requests(
    client_read: OwnedReadHalf,
    server_write: &mut OwnedWriteHalf,
    client_write: &Mutex<OwnedWriteHalf>,
    state: &SharedState,
) -> io::Result<()> {
    let mut reader = BufReader::new(client_read);
    let mut sids: HashMap<String, String> = HashMap::new();
    while let Some(frame) = read_frame(&mut reader).await? {
        let op = frame.op();
        let args = frame.args();
        if op == "SUB" {
            sids.insert(args[1].to_string(), args[args.len() - 1].to_string());
        }
        if op != "PUB" && op != "HPUB" {
            server_write.write_all(&frame.bytes()).await?;
            continue;
        }

        let request = ApiRequest::parse(args[1]);
        let has_reply = (op == "PUB" && args.len() == 4) || (op == "HPUB" && args.len() == 5);
        let reply = has_reply.then(|| args[2]);
        let mut number = ProxyCounts::default();
        state.send_modify(|state| {
            request.count(&mut state.counts);
            number = state.counts;
        });
        if request.is_held(&state.borrow().faults) {
            state.send_modify(|state| state.held_requests += 1);
            let _ = state
                .subscribe()
                .wait_for(|state| !request.is_held(&state.faults))
                .await;
            state.send_modify(|state| state.held_requests -= 1);
        }
        let mut outcome = Outcome::default();
        state.send_modify(|state| outcome = state.handle(request, number, frame.bytes(), reply));

        for bytes in outcome.to_server {
            server_write.write_all(&bytes).await?;
        }
        if let Some(status) = outcome.status {
            let reply = reply.ok_or_else(|| io::Error::other("a request without a reply"))?;
            let sid = subscription_id(&sids, reply)
                .ok_or_else(|| io::Error::other(format!("no subscription for {reply}")))?;
            let message = status_message(reply, sid, status);
            client_write.lock().await.write_all(&message).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::{ApiRequest, subscription_id};
    use std::collections::HashMap;

    #[test]
    fn api_requests_parse_from_subjects() {
        for (subject, request) in [
            ("$JS.API.STREAM.INFO.str", ApiRequest::StreamInfo),
            ("$JS.API.CONSUMER.NAMES.str", ApiRequest::ConsumerNames),
            (
                "$JS.API.CONSUMER.CREATE.str.c1.sub",
                ApiRequest::Create("c1"),
            ),
            ("$JS.API.CONSUMER.CREATE.str.c1", ApiRequest::Create("c1")),
            ("$JS.API.CONSUMER.DELETE.str.c1", ApiRequest::Delete("c1")),
            ("$JS.API.CONSUMER.MSG.NEXT.str.c1", ApiRequest::Pull),
            ("$JS.API.CONSUMER.INFO.str.c1", ApiRequest::Other),
            ("sub", ApiRequest::Other),
        ] {
            assert_eq!(ApiRequest::parse(subject), request, "{subject}");
        }
    }

    #[test]
    fn replies_find_exact_and_wildcard_subscriptions() {
        let sids = HashMap::from([
            ("_INBOX.a".to_string(), "1".to_string()),
            ("_INBOX.b.*".to_string(), "0".to_string()),
        ]);
        assert_eq!(subscription_id(&sids, "_INBOX.a"), Some("1"));
        assert_eq!(subscription_id(&sids, "_INBOX.b.x"), Some("0"));
        assert_eq!(subscription_id(&sids, "_INBOX.c.x"), None);
    }
}
