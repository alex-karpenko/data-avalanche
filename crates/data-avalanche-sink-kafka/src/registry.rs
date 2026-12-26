//! The schema registry an Avro or Protobuf sink registers its schemas with (M20d, M20e):
//! Confluent Schema Registry's REST API (`POST /subjects/<subject>/versions`), which Karapace and
//! Apicurio's compatibility API speak too. Registering is idempotent: the same schema under the
//! same subject answers the id it was given first, so each (subject, type, schema) is asked once
//! per process and its id kept. The registry's compatibility check decides whether a new schema is taken: a
//! refusal names the rule and the field (probe K6).

use std::collections::HashMap;
use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use data_avalanche_kafka::Tls;

/// How long one registry request may take.
pub const REGISTRY_TIMEOUT: Duration = Duration::from_secs(30);

/// The subjects a table's schemas are registered under, as Confluent's serializers name them
/// (`subject.name.strategy`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SubjectStrategy {
    /// `<topic>-key` and `<topic>-value` (`TopicNameStrategy`, the serializers' default).
    #[default]
    Topic,
    /// The record's full name (`RecordNameStrategy`).
    Record,
    /// `<topic>-<record's full name>` (`TopicRecordNameStrategy`).
    TopicRecord,
}

impl SubjectStrategy {
    /// The subject of a key's (`key`) or a value's schema, `record` its record's full name.
    pub fn subject(self, topic: &str, record: &str, key: bool) -> String {
        match self {
            Self::Topic => format!("{topic}-{}", if key { "key" } else { "value" }),
            Self::Record => record.to_owned(),
            Self::TopicRecord => format!("{topic}-{record}"),
        }
    }
}

/// A schema's type, the registry's `schemaType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SchemaType {
    /// The registry's default: a registration leaves `schemaType` out.
    Avro,
    /// `PROTOBUF`: a `.proto` file's text.
    Protobuf,
}

/// Basic authentication's user and password.
#[derive(Clone, PartialEq, Eq)]
pub struct BasicAuth {
    pub user: String,
    pub password: String,
}

impl fmt::Debug for BasicAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BasicAuth")
            .field("user", &self.user)
            .field("password", &"••••••")
            .finish()
    }
}

/// Where the registry is and how to authenticate to it (config `sink.kafka.schema_registry`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistryConfig {
    /// `http(s)://host[:port][/path]`.
    pub url: String,
    pub auth: Option<BasicAuth>,
    /// The CA (`None`: the system's roots) and a client certificate, for an `https://` URL.
    pub tls: Tls,
    pub subject_strategy: SubjectStrategy,
}

impl RegistryConfig {
    /// No authentication, the system's roots, the topic strategy.
    pub fn new(url: &str) -> Self {
        Self {
            url: url.to_owned(),
            auth: None,
            tls: Tls::default(),
            subject_strategy: SubjectStrategy::Topic,
        }
    }
}

/// Why a registration failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RegistryError {
    /// The client can't be built (a CA or a client certificate that isn't PEM).
    #[error("the schema registry's client: {0}")]
    Client(String),
    /// No answer: the registry is down, unreachable, or slower than [`REGISTRY_TIMEOUT`].
    #[error("the schema registry at {url} doesn't answer: {detail}")]
    Unreachable { url: String, detail: String },
    /// The registry refused the request (a 4xx): an incompatible schema (409), an invalid one
    /// (422), credentials it doesn't take (401, 403).
    #[error("the schema registry refused subject {subject:?}'s schema ({status}): {message}")]
    Refused {
        subject: String,
        status: u16,
        message: String,
    },
    /// The registry failed (a 5xx, a 429), or answered something that isn't an id.
    #[error("the schema registry failed on subject {subject:?} ({status}): {message}")]
    Failed {
        subject: String,
        status: u16,
        message: String,
    },
}

impl RegistryError {
    /// Whether the same request may succeed later: the registry down, failing or busy; not a
    /// refusal or a client the config can't build.
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Unreachable { .. } | Self::Failed { .. })
    }
}

/// The registry's answer to a registration, and its error body.
#[derive(serde::Deserialize)]
struct Registered {
    id: u32,
}

#[derive(serde::Deserialize)]
struct ErrorBody {
    message: Option<String>,
}

/// A registry client and the ids it was given.
pub struct SchemaRegistry {
    url: String,
    http: reqwest::Client,
    auth: Option<BasicAuth>,
    strategy: SubjectStrategy,
    ids: Mutex<HashMap<(String, SchemaType, String), u32>>,
}

impl fmt::Debug for SchemaRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SchemaRegistry")
            .field("url", &self.url)
            .field("auth", &self.auth)
            .field("strategy", &self.strategy)
            .finish_non_exhaustive()
    }
}

impl SchemaRegistry {
    /// A client of `config`: over TLS it trusts `tls.ca` alone when given, else the system's
    /// roots, and presents `tls.cert` when given; redirects and proxies aren't followed (a
    /// redirect would carry the credentials elsewhere).
    ///
    /// # Errors
    /// [`RegistryError::Client`]: a PEM that doesn't parse, or a client that can't be built.
    pub fn new(config: &RegistryConfig) -> Result<Self, RegistryError> {
        let client = |e: reqwest::Error| RegistryError::Client(e.to_string());
        let mut b = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(REGISTRY_TIMEOUT);
        if let Some(ca) = &config.tls.ca {
            let certs = reqwest::Certificate::from_pem_bundle(ca.as_bytes()).map_err(client)?;
            // Text without a certificate parses as none, and would trust nothing.
            if certs.is_empty() {
                return Err(RegistryError::Client(
                    "tls.ca holds no PEM certificate".into(),
                ));
            }
            b = b.tls_certs_only(certs);
        }
        match (&config.tls.cert, &config.tls.key) {
            (Some(cert), Some(key)) => {
                let pem = format!("{cert}\n{key}");
                b = b.identity(reqwest::Identity::from_pem(pem.as_bytes()).map_err(client)?);
            }
            (None, None) => {}
            _ => {
                return Err(RegistryError::Client(
                    "tls.cert and tls.key go together".into(),
                ));
            }
        }
        let url = config.url.trim_end_matches('/');
        match reqwest::Url::parse(url) {
            Ok(u) if matches!(u.scheme(), "http" | "https") && u.has_host() => {}
            Ok(_) => {
                return Err(RegistryError::Client(format!(
                    "schema_registry.url {:?} isn't an http:// or https:// URL",
                    shown_location(url)
                )));
            }
            Err(e) => {
                return Err(RegistryError::Client(format!(
                    "schema_registry.url {:?} isn't a URL: {e}",
                    shown_location(url)
                )));
            }
        }
        Ok(Self {
            url: url.to_owned(),
            http: b.build().map_err(client)?,
            auth: config.auth.clone(),
            strategy: config.subject_strategy,
            ids: Mutex::new(HashMap::new()),
        })
    }

    /// The subject strategy the registry's subjects follow.
    pub fn strategy(&self) -> SubjectStrategy {
        self.strategy
    }

    /// The id of `schema` (of type `kind`) under `subject`: the one kept, else registered (the
    /// registry checks it against the subject's earlier versions first).
    ///
    /// # Errors
    /// [`RegistryError`]: unreachable or failing (transient), or refused (permanent).
    pub async fn register(
        &self,
        subject: &str,
        kind: SchemaType,
        schema: &str,
    ) -> Result<u32, RegistryError> {
        let key = (subject.to_owned(), kind, schema.to_owned());
        if let Some(id) = self.ids.lock().expect("not poisoned").get(&key) {
            return Ok(*id);
        }
        let body = match kind {
            SchemaType::Avro => serde_json::json!({ "schema": schema }),
            SchemaType::Protobuf => {
                serde_json::json!({ "schemaType": "PROTOBUF", "schema": schema })
            }
        }
        .to_string();
        let mut req = self
            .http
            .post(format!(
                "{}/subjects/{}/versions",
                self.url,
                path_segment(subject)
            ))
            .header("content-type", "application/vnd.schemaregistry.v1+json")
            .header("accept", "application/vnd.schemaregistry.v1+json")
            .body(body);
        if let Some(a) = &self.auth {
            req = req.basic_auth(&a.user, Some(&a.password));
        }
        let unreachable = |e: reqwest::Error| RegistryError::Unreachable {
            url: self.url.clone(),
            detail: cause(e),
        };
        let answer = req.send().await.map_err(unreachable)?;
        let status = answer.status().as_u16();
        let answer_location = answer
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let text = answer.text().await.map_err(unreachable)?;
        let message = || {
            serde_json::from_str::<ErrorBody>(&text)
                .ok()
                .and_then(|b| b.message)
                .unwrap_or_else(|| text.clone())
                .chars()
                .take(512)
                .collect::<String>()
        };
        let id = match status {
            200..=299 => {
                serde_json::from_str::<Registered>(&text)
                    .map_err(|e| RegistryError::Failed {
                        subject: subject.to_owned(),
                        status,
                        message: format!("an answer without an id ({e})"),
                    })?
                    .id
            }
            429 => {
                return Err(RegistryError::Failed {
                    subject: subject.to_owned(),
                    status,
                    message: message(),
                });
            }
            300..=399 => {
                let location = answer_location
                    .as_deref()
                    .map_or_else(|| "nowhere".to_owned(), shown_location);
                return Err(RegistryError::Refused {
                    subject: subject.to_owned(),
                    status,
                    message: format!(
                        "the registry answered with a redirect (to {location}); redirects aren't followed: set schema_registry.url to the registry's own address"
                    ),
                });
            }
            400..=499 => {
                return Err(RegistryError::Refused {
                    subject: subject.to_owned(),
                    status,
                    message: message(),
                });
            }
            _ => {
                return Err(RegistryError::Failed {
                    subject: subject.to_owned(),
                    status,
                    message: message(),
                });
            }
        };
        self.ids.lock().expect("not poisoned").insert(key, id);
        Ok(id)
    }
}

/// `subject` as one URL path segment: every byte but the unreserved ones percent-encoded.
fn path_segment(subject: &str) -> String {
    let mut out = String::with_capacity(subject.len());
    for b in subject.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// A redirect's `Location` for an error text: its scheme, host, port and path only. Userinfo, a
/// query and a fragment can carry credentials or tokens, so none of them is shown; an address
/// that still holds an `@` is replaced by a fixed text.
fn shown_location(raw: &str) -> String {
    const CREDENTIALS: &str = "an address with credentials in it";
    let shown = match reqwest::Url::parse(raw) {
        Ok(url) => match url.host_str() {
            Some(host) => {
                let port = url.port().map(|p| format!(":{p}")).unwrap_or_default();
                format!("{}://{host}{port}{}", url.scheme(), url.path())
            }
            None => format!("{}:{}", url.scheme(), url.path()),
        },
        Err(_) => raw.split(['?', '#']).next().unwrap_or_default().to_owned(),
    };
    if shown.contains('@') {
        CREDENTIALS.to_owned()
    } else {
        shown
    }
}

/// A request error with its sources: reqwest's own text alone hides why a connection failed.
fn cause(e: reqwest::Error) -> String {
    let e = e.without_url();
    // reqwest's text names the request's URL, which `Unreachable` carries on its own.
    let mut out = e.to_string();
    let mut source = std::error::Error::source(&e);
    while let Some(s) = source {
        out.push_str(": ");
        out.push_str(&s.to_string());
        source = s.source();
    }
    out
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::Receiver;

    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use data_avalanche_testkit::{HttpRequest, ServerTls, fake_http};
    use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};

    use super::*;

    fn answering(status: u16, body: &str) -> (String, Receiver<HttpRequest>) {
        let body = body.to_owned();
        fake_http(Box::new(move |_| (status, body.clone())), None)
    }

    #[test]
    fn each_strategy_names_its_subjects() {
        let (topic, record) = ("shop.public.t", "shop.public.t.Envelope");
        assert_eq!(
            SubjectStrategy::Topic.subject(topic, record, false),
            "shop.public.t-value"
        );
        assert_eq!(
            SubjectStrategy::Topic.subject(topic, "shop.public.t.Key", true),
            "shop.public.t-key"
        );
        assert_eq!(
            SubjectStrategy::Record.subject(topic, record, false),
            record
        );
        assert_eq!(
            SubjectStrategy::TopicRecord.subject("cdc.events", record, false),
            "cdc.events-shop.public.t.Envelope"
        );
        assert_eq!(path_segment("a/b c"), "a%2Fb%20c");
    }

    #[tokio::test]
    async fn a_schema_is_registered_once_and_its_id_kept() {
        let (url, requests) = answering(200, r#"{"id":5,"version":1}"#);
        let r = SchemaRegistry::new(&RegistryConfig::new(&format!("{url}/"))).unwrap();
        assert_eq!(
            r.register("shop.public.t-value", SchemaType::Avro, "\"long\"")
                .await,
            Ok(5)
        );
        assert_eq!(
            r.register("shop.public.t-value", SchemaType::Avro, "\"long\"")
                .await,
            Ok(5)
        );
        let req = requests.try_recv().unwrap();
        assert!(requests.try_recv().is_err(), "asked once");
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/subjects/shop.public.t-value/versions");
        assert_eq!(
            req.header("content-type"),
            Some("application/vnd.schemaregistry.v1+json")
        );
        let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
        assert_eq!(body, serde_json::json!({ "schema": "\"long\"" }));
        assert_eq!(req.header("authorization"), None);
    }

    #[tokio::test]
    async fn a_protobuf_schema_names_its_type_and_is_kept_apart() {
        let (url, requests) = answering(200, r#"{"id":9}"#);
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let text = "syntax = \"proto3\";\npackage p;\n\nmessage Key {\n  int32 id = 1;\n}\n";
        assert_eq!(r.register("p-key", SchemaType::Protobuf, text).await, Ok(9));
        assert_eq!(r.register("p-key", SchemaType::Protobuf, text).await, Ok(9));
        let body: serde_json::Value =
            serde_json::from_slice(&requests.try_recv().unwrap().body).unwrap();
        assert_eq!(
            body,
            serde_json::json!({ "schemaType": "PROTOBUF", "schema": text })
        );
        assert!(requests.try_recv().is_err(), "asked once");
        // The same text as another type is another schema: asked again.
        assert_eq!(r.register("p-key", SchemaType::Avro, text).await, Ok(9));
        let body: serde_json::Value =
            serde_json::from_slice(&requests.try_recv().unwrap().body).unwrap();
        assert_eq!(
            body,
            serde_json::json!({ "schema": text }),
            "AVRO, the default"
        );
    }

    #[tokio::test]
    async fn basic_authentication_goes_with_every_request() {
        let (url, requests) = answering(200, r#"{"id":1}"#);
        let mut c = RegistryConfig::new(&url);
        c.auth = Some(BasicAuth {
            user: "sr".into(),
            password: "sr-secret".into(),
        });
        let r = SchemaRegistry::new(&c).unwrap();
        r.register("s", SchemaType::Avro, "\"int\"").await.unwrap();
        let want = format!("Basic {}", STANDARD.encode("sr:sr-secret"));
        assert_eq!(
            requests.try_recv().unwrap().header("authorization"),
            Some(want.as_str())
        );
        assert!(!format!("{r:?}").contains("sr-secret"), "{r:?}");
    }

    #[tokio::test]
    async fn a_refusal_is_permanent_and_a_failure_transient() {
        let incompatible = r#"{"error_code":40901,"message":"Schema being registered is incompatible with an earlier schema for subject \"s\", details: [{errorType:\"READER_FIELD_MISSING_DEFAULT_VALUE\"}]"}"#;
        for (status, body, transient, said) in [
            (
                409,
                incompatible,
                false,
                "READER_FIELD_MISSING_DEFAULT_VALUE",
            ),
            (
                422,
                r#"{"error_code":42201,"message":"Invalid schema"}"#,
                false,
                "Invalid schema",
            ),
            (401, "Unauthorized", false, "Unauthorized"),
            (
                500,
                r#"{"error_code":50001,"message":"store error"}"#,
                true,
                "store error",
            ),
            (429, "slow down", true, "slow down"),
            (200, r#"{"version":1}"#, true, "without an id"),
            (301, "", false, "redirect (to nowhere)"),
        ] {
            let (url, _requests) = answering(status, body);
            let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
            let e = r
                .register("s", SchemaType::Avro, "\"int\"")
                .await
                .unwrap_err();
            assert_eq!(e.is_transient(), transient, "{status}: {e}");
            assert!(e.to_string().contains(said), "{status}: {e}");
            // Nothing kept: the next call asks again.
            assert!(r.ids.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn a_location_is_shown_without_credentials() {
        assert_eq!(
            shown_location("https://u:p@reg.example/x"),
            "https://reg.example/x"
        );
        assert_eq!(shown_location("/subjects/x"), "/subjects/x");
        assert_eq!(shown_location("a@b"), "an address with credentials in it");
        assert_eq!(
            shown_location("https://reg.example/x?token=s#f"),
            "https://reg.example/x"
        );
        assert_eq!(
            shown_location("https://reg.example:8443/x"),
            "https://reg.example:8443/x"
        );
        assert_eq!(
            shown_location("mailto:u@x"),
            "an address with credentials in it"
        );
        assert_eq!(shown_location("/subjects/x?code=1"), "/subjects/x");
    }

    #[test]
    fn a_url_that_does_not_parse_is_a_client_error() {
        for url in [
            "https://registry:99999",
            "ftp://registry",
            "registry:8081",
            "",
        ] {
            let e = SchemaRegistry::new(&RegistryConfig::new(url)).err();
            assert!(matches!(e, Some(RegistryError::Client(_))), "{url}: {e:?}");
        }
    }

    #[tokio::test]
    async fn a_message_is_capped_at_512_characters() {
        let body = format!(r#"{{"error_code":42201,"message":"{}"}}"#, "x".repeat(600));
        let (url, _requests) = answering(422, &body);
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let e = r
            .register("s", SchemaType::Avro, "\"int\"")
            .await
            .unwrap_err();
        assert_eq!(e.to_string().matches('x').count(), 512, "{e}");
    }

    #[tokio::test]
    async fn a_registry_that_isnt_there_is_unreachable() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let url = format!("http://127.0.0.1:{port}");
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let e = r
            .register("s", SchemaType::Avro, "\"int\"")
            .await
            .unwrap_err();
        assert!(matches!(e, RegistryError::Unreachable { .. }), "{e}");
        assert!(e.is_transient());
        assert_eq!(e.to_string().matches(&url).count(), 1, "the URL once: {e}");
    }

    /// A CA, the server's certificate for `localhost` and a client's, all signed by it: PEMs.
    struct Pki {
        ca: String,
        server: (String, String),
        client: (String, String),
    }

    fn pki() -> Pki {
        let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = CertifiedIssuer::self_signed(ca, KeyPair::generate().unwrap()).unwrap();
        let leaf = |names: Vec<String>| {
            let key = KeyPair::generate().unwrap();
            let cert = CertificateParams::new(names)
                .unwrap()
                .signed_by(&key, &ca)
                .unwrap();
            (cert.pem(), key.serialize_pem())
        };
        Pki {
            ca: ca.pem(),
            server: leaf(vec!["localhost".into()]),
            client: leaf(vec!["avalanche".into()]),
        }
    }

    #[tokio::test]
    async fn over_tls_it_trusts_the_ca_and_presents_its_certificate() {
        let pki = pki();
        let (url, requests) = fake_http(
            Box::new(|_| (200, r#"{"id":3}"#.into())),
            Some(ServerTls {
                cert_pem: pki.server.0.clone(),
                key_pem: pki.server.1.clone(),
                client_ca_pem: Some(pki.ca.clone()),
            }),
        );
        let mut c = RegistryConfig::new(&url);
        c.tls = Tls {
            ca: Some(pki.ca.clone()),
            cert: Some(pki.client.0.clone()),
            key: Some(pki.client.1.clone()),
        };
        let r = SchemaRegistry::new(&c).unwrap();
        assert_eq!(r.register("s", SchemaType::Avro, "\"int\"").await, Ok(3));
        assert!(requests.try_recv().is_ok());
        // Without the client certificate the server refuses the handshake.
        c.tls.cert = None;
        c.tls.key = None;
        let e = SchemaRegistry::new(&c)
            .unwrap()
            .register("s", SchemaType::Avro, "\"int\"")
            .await
            .unwrap_err();
        assert!(matches!(e, RegistryError::Unreachable { .. }), "{e}");
        // Without the CA the server's certificate isn't trusted (the system's roots don't
        // have it).
        c.tls = Tls::default();
        let e = SchemaRegistry::new(&c)
            .unwrap()
            .register("s", SchemaType::Avro, "\"int\"")
            .await
            .unwrap_err();
        assert!(matches!(e, RegistryError::Unreachable { .. }), "{e}");
        assert!(requests.try_recv().is_err(), "no request got through");
        // A CA that isn't PEM is the client's error.
        c.tls.ca = Some("not a certificate".into());
        assert!(matches!(
            SchemaRegistry::new(&c),
            Err(RegistryError::Client(_))
        ));
        // A certificate without its key (or the key without its certificate) is the config's
        // mistake, not a connection that fails later.
        let mut half = RegistryConfig::new("https://localhost:1");
        half.tls.cert = Some("cert".into());
        assert!(matches!(
            SchemaRegistry::new(&half),
            Err(RegistryError::Client(m)) if m == "tls.cert and tls.key go together"
        ));
        half.tls.cert = None;
        half.tls.key = Some("key".into());
        assert!(matches!(
            SchemaRegistry::new(&half),
            Err(RegistryError::Client(_))
        ));
    }
}
