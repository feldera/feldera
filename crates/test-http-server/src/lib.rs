//! An HTTP server for tests that serves an actix-web [`App`] on a free local port.
//!
//! The server runs on its own actix system in a background thread, so tests can
//! start it from synchronous code and from any async runtime. Requests go
//! through an awc client. Dropping the [`TestServer`] stops the server.

use std::{
    net::{SocketAddr, TcpListener},
    sync::mpsc,
    thread,
    time::Duration,
};

use actix_web::{
    App, Error, HttpServer,
    body::MessageBody,
    dev::{ServerHandle, ServiceFactory, ServiceRequest, ServiceResponse},
    rt::System,
};
use awc::{Client, ClientRequest, Connector, http::Method};

pub use awc::error::PayloadError;

/// actix-web's default time for a client to send the request head.
const DEFAULT_CLIENT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// A running test server and a client that sends requests to it.
pub struct TestServer {
    addr: SocketAddr,
    client: Client,
    server: ServerHandle,
    system: System,
}

/// Starts a test server for the app that `factory` builds, with one worker.
pub fn start<F, T, B>(factory: F) -> TestServer
where
    F: Fn() -> App<T> + Send + Clone + 'static,
    T: ServiceFactory<
            ServiceRequest,
            Config = (),
            Response = ServiceResponse<B>,
            Error = Error,
            InitError = (),
        > + 'static,
    B: MessageBody + 'static,
{
    start_with(DEFAULT_CLIENT_REQUEST_TIMEOUT, factory)
}

/// Like [`start`], but the server gives a client `client_request_timeout` to
/// send the request head.
pub fn start_with<F, T, B>(client_request_timeout: Duration, factory: F) -> TestServer
where
    F: Fn() -> App<T> + Send + Clone + 'static,
    T: ServiceFactory<
            ServiceRequest,
            Config = (),
            Response = ServiceResponse<B>,
            Error = Error,
            InitError = (),
        > + 'static,
    B: MessageBody + 'static,
{
    let (started_tx, started_rx) = mpsc::channel();
    thread::spawn(move || {
        System::new().block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let server = HttpServer::new(factory)
                .workers(1)
                .disable_signals()
                .system_exit()
                .client_request_timeout(client_request_timeout)
                .listen(listener)
                .unwrap()
                .run();
            started_tx
                .send((System::current(), server.handle(), addr))
                .unwrap();
            server.await.unwrap();
        });
    });
    let (system, server, addr) = started_rx.recv().unwrap();

    // A new connection for each request, so a request never waits on a
    // connection that the server is about to close.
    let connector = Connector::new()
        .conn_lifetime(Duration::ZERO)
        .timeout(Duration::from_secs(30));
    TestServer {
        addr,
        client: Client::builder().connector(connector).finish(),
        server,
        system,
    }
}

impl TestServer {
    /// The address the server listens on.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The URL of `path` on the server.
    pub fn url(&self, path: &str) -> String {
        format!("http://{}/{}", self.addr, path.trim_start_matches('/'))
    }

    /// A request with `method` for `path`.
    pub fn request(&self, method: Method, path: impl AsRef<str>) -> ClientRequest {
        self.client.request(method, self.url(path.as_ref()))
    }

    /// A `GET` request for `path`.
    pub fn get(&self, path: impl AsRef<str>) -> ClientRequest {
        self.request(Method::GET, path)
    }

    /// A `POST` request for `path`.
    pub fn post(&self, path: impl AsRef<str>) -> ClientRequest {
        self.request(Method::POST, path)
    }

    /// A `PUT` request for `path`.
    pub fn put(&self, path: impl AsRef<str>) -> ClientRequest {
        self.request(Method::PUT, path)
    }

    /// A `PATCH` request for `path`.
    pub fn patch(&self, path: impl AsRef<str>) -> ClientRequest {
        self.request(Method::PATCH, path)
    }

    /// A `DELETE` request for `path`.
    pub fn delete(&self, path: impl AsRef<str>) -> ClientRequest {
        self.request(Method::DELETE, path)
    }

    /// Stops the server and waits until it no longer accepts connections.
    pub async fn stop(self) {
        self.server.stop(true).await;
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        // Stopping the system also ends the server thread.
        drop(self.server.stop(true));
        self.system.stop();
    }
}

#[cfg(test)]
mod tests {
    use actix_web::{App, HttpResponse, web};

    use super::{start, start_with};
    use std::{
        io::Read,
        net::TcpStream,
        thread,
        time::{Duration, Instant},
    };

    #[actix_web::test]
    async fn serves_the_app() {
        let server = start(|| App::new().route("/hi", web::get().to(|| async { "hello" })));
        assert_eq!(server.url("hi"), server.url("/hi"));

        let mut response = server.get("/hi").send().await.unwrap();
        assert!(response.status().is_success());
        assert_eq!(response.body().await.unwrap(), "hello");

        let response = server.post("/hi").send().await.unwrap();
        assert_eq!(response.status(), 405, "the route only takes GET");
    }

    #[test]
    fn starts_outside_a_runtime() {
        let server = start_with(Duration::from_secs(60), || {
            App::new().route("/", web::get().to(HttpResponse::Ok))
        });
        let addr = server.addr();
        assert!(addr.ip().is_loopback());
        assert_ne!(addr.port(), 0);
    }

    #[test]
    fn dropping_the_server_closes_its_port() {
        let server = start(|| App::new().route("/", web::get().to(HttpResponse::Ok)));
        let addr = server.addr();
        assert!(TcpStream::connect(addr).is_ok());
        drop(server);

        // The server thread shuts down in the background.
        let deadline = Instant::now() + Duration::from_secs(10);
        while TcpStream::connect(addr).is_ok() {
            assert!(Instant::now() < deadline, "port still open");
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[actix_web::test]
    async fn stop_closes_the_port() {
        let server = start(|| App::new().route("/", web::get().to(HttpResponse::Ok)));
        let addr = server.addr();
        server.stop().await;
        assert!(TcpStream::connect(addr).is_err());
    }

    #[test]
    fn start_with_applies_the_client_request_timeout() {
        let server = start_with(Duration::from_millis(200), || {
            App::new().route("/", web::get().to(HttpResponse::Ok))
        });

        // Send nothing, so the server must answer 408 after the timeout.
        let mut stream = TcpStream::connect(server.addr()).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut response = String::new();
        let _ = stream.read_to_string(&mut response);
        assert!(response.starts_with("HTTP/1.1 408"), "{response:?}");
    }
}
