//! A fake HTTP/1.1 server on a thread of its own, for clients the tests can't point at a real
//! service (the Kafka sink's schema registry with basic authentication and TLS): each request is
//! answered by a closure, then handed over. Plain HTTP, or TLS with a certificate the test makes,
//! optionally requiring a client certificate signed by a CA the test makes too.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use rustls::RootCertStore;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;

/// One request the server took.
#[derive(Debug, Clone)]
pub struct HttpRequest {
    pub method: String,
    /// The path and the query.
    pub path: String,
    /// Each header, its name lowercased, its value trimmed, in the order sent.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpRequest {
    /// The value of header `name` (lowercase).
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }
}

/// The TLS of a [`fake_http`] server: its certificate (for `localhost`) and key, and the CA a
/// client's certificate must be signed by (`None`: no client certificate asked for).
#[derive(Debug, Clone)]
pub struct ServerTls {
    pub cert_pem: String,
    pub key_pem: String,
    pub client_ca_pem: Option<String>,
}

/// What the server answers: the status and a JSON body.
pub type Answer = Box<dyn Fn(&HttpRequest) -> (u16, String) + Send>;

/// A server on `127.0.0.1` (TLS: `localhost`): its base URL and the requests it takes. A
/// connection whose TLS handshake fails (an untrusted server, a missing client certificate) is
/// dropped, and nothing is handed over.
///
/// # Panics
/// When it can't bind a port or the PEM doesn't parse. A request with a bad `content-length`, or
/// a body shorter than it, is answered `400` and dropped.
#[must_use]
pub fn fake_http(answer: Answer, tls: Option<ServerTls>) -> (String, mpsc::Receiver<HttpRequest>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = mpsc::channel();
    let Some(tls) = tls else {
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                if !serve(stream(conn.unwrap()), &answer, &tx) {
                    return;
                }
            }
        });
        return (format!("http://127.0.0.1:{port}"), rx);
    };
    let config = Arc::new(server_config(&tls));
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let tls = rustls::ServerConnection::new(Arc::clone(&config)).unwrap();
            let mut stream = rustls::StreamOwned::new(tls, stream(conn.unwrap()));
            // The handshake runs first: a client that refuses it, or that the server refuses,
            // ends here.
            if stream.conn.complete_io(&mut stream.sock).is_err() {
                continue;
            }
            if !serve(stream, &answer, &tx) {
                return;
            }
        }
    });
    (format!("https://localhost:{port}"), rx)
}

/// A stalled client mustn't hold the server's thread for ever: a read gives up after this.
const READ_TIMEOUT: Duration = Duration::from_secs(10);

fn stream(conn: std::net::TcpStream) -> std::net::TcpStream {
    conn.set_read_timeout(Some(READ_TIMEOUT)).unwrap();
    conn
}

fn server_config(tls: &ServerTls) -> rustls::ServerConfig {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let certs = CertificateDer::pem_slice_iter(tls.cert_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(tls.key_pem.as_bytes()).unwrap();
    let builder = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .unwrap();
    let builder = match &tls.client_ca_pem {
        None => builder.with_no_client_auth(),
        Some(ca) => {
            let mut roots = RootCertStore::empty();
            for c in CertificateDer::pem_slice_iter(ca.as_bytes()) {
                roots.add(c.unwrap()).unwrap();
            }
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .unwrap();
            builder.with_client_cert_verifier(verifier)
        }
    };
    builder.with_single_cert(certs, key).unwrap()
}

/// Reads one request from `conn`, hands it over, and answers it; false once nobody takes them.
fn serve<S: Read + Write>(mut conn: S, answer: &Answer, tx: &mpsc::Sender<HttpRequest>) -> bool {
    let request = {
        let mut reader = BufReader::new(&mut conn);
        let mut line = String::new();
        if reader.read_line(&mut line).is_err() || line.is_empty() {
            return true;
        }
        let mut parts = line.split(' ');
        let method = parts.next().unwrap_or_default().to_owned();
        let path = parts.next().unwrap_or_default().to_owned();
        let mut headers = vec![];
        let mut length = 0;
        loop {
            let mut header = String::new();
            if reader.read_line(&mut header).is_err() {
                return true;
            }
            if header == "\r\n" || header.is_empty() {
                break;
            }
            if let Some((name, value)) = header.split_once(':') {
                let (name, value) = (name.trim().to_ascii_lowercase(), value.trim().to_owned());
                if name == "content-length" {
                    let Ok(n) = value.parse() else {
                        return bad_request(conn);
                    };
                    length = n;
                }
                headers.push((name, value));
            }
        }
        let mut body = vec![0; length];
        if reader.read_exact(&mut body).is_err() {
            drop(reader);
            return bad_request(conn);
        }
        HttpRequest {
            method,
            path,
            headers,
            body,
        }
    };
    let (status, body) = answer(&request);
    let taken = tx.send(request).is_ok();
    let head = format!(
        "HTTP/1.1 {status} S\r\ncontent-type: application/vnd.schemaregistry.v1+json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    let _ = conn.write_all(head.as_bytes());
    let _ = conn.write_all(body.as_bytes());
    let _ = conn.flush();
    taken
}

/// Answers `400` to a request that couldn't be read, and goes on to the next connection.
fn bad_request<S: Write>(mut conn: S) -> bool {
    let _ = conn.write_all(
        b"HTTP/1.1 400 Bad Request\r\ncontent-length: 11\r\nconnection: close\r\n\r\nbad request",
    );
    let _ = conn.flush();
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exchange(url: &str, request: &str) -> String {
        let mut conn = std::net::TcpStream::connect(url.trim_start_matches("http://")).unwrap();
        conn.write_all(request.as_bytes()).unwrap();
        let mut out = String::new();
        conn.read_to_string(&mut out).unwrap();
        out
    }

    #[test]
    fn a_bad_request_is_answered_400_and_the_server_goes_on() {
        let (url, requests) = fake_http(Box::new(|_| (200, "{}".into())), None);
        let bad = exchange(&url, "POST /x HTTP/1.1\r\ncontent-length: abc\r\n\r\n");
        assert!(bad.starts_with("HTTP/1.1 400"), "{bad}");
        let good = exchange(&url, "GET /y HTTP/1.1\r\n\r\n");
        assert!(good.starts_with("HTTP/1.1 200"), "{good}");
        assert_eq!(requests.recv().unwrap().path, "/y");
    }
}
