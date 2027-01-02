//! The schema registry an Avro or Protobuf sink registers its schemas with (M20d, M20e), and the
//! Kafka source reads its writers' schemas from (1.5.0 M21c: by id, and a subject's latest):
//! Confluent Schema Registry's REST API (`POST /subjects/<subject>/versions`), which Karapace and
//! Apicurio's compatibility API speak too. Registering is idempotent: the same schema under the
//! same subject answers the id it was given first, so each (subject, type, schema) is asked once
//! per process and its id kept. The registry's compatibility check decides whether a new schema
//! is taken: a refusal names the rule and the field (probe K6).

use std::collections::HashMap;
use std::fmt;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use data_avalanche_core::SinkIncident;

use crate::Tls;

/// How many schemas one [`SchemaRegistry::references`] call reads at most.
pub const MAX_REFERENCES: usize = 256;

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
    /// The registry holds no schema of this id (a 404 on `/schemas/ids/<id>`).
    #[error("the schema registry holds no schema with id {id}")]
    NoSchema { id: u32 },
    /// A schema's references can't be read as a set: too many, or one import name for two
    /// schemas. Permanent.
    #[error("the schema registry: schema id {id}'s references: {detail}")]
    References { id: u32, detail: String },
    /// A read the registry refused (a 4xx, a redirect, a schema type that isn't Avro or
    /// Protobuf), or answered with a 2xx that isn't its JSON.
    #[error("the schema registry refused {what} ({status}): {message}")]
    ReadRefused {
        what: String,
        status: u16,
        message: String,
    },
    /// A read the registry failed (a 5xx, a 429, a 408).
    #[error("the schema registry failed on {what} ({status}): {message}")]
    ReadFailed {
        what: String,
        status: u16,
        message: String,
    },
    /// The registry failed (a 5xx, a 429, a 408), or answered something that isn't an id.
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
        matches!(
            self,
            Self::Unreachable { .. } | Self::Failed { .. } | Self::ReadFailed { .. }
        )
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
    /// The schemas read by id: an id's schema never changes.
    by_id: Mutex<HashMap<u32, RegisteredSchema>>,
    /// The schemas read by (subject, version), for references: a version never changes.
    by_version: Mutex<HashMap<(String, u32), RegisteredSchema>>,
    /// The last request's outcome: answered, or failed with its error (the console's Sink panel).
    /// An id or a schema kept sends no request, so it doesn't change it.
    last_answer: Mutex<Option<SinkIncident>>,
}

/// A schema the registry holds: its id, type, text and the imports it references.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredSchema {
    pub id: u32,
    pub kind: SchemaType,
    pub text: String,
    pub references: Vec<SchemaReference>,
}

/// An import of a Protobuf schema (or a named type of an Avro one): the name it is imported
/// as, and the subject and version that hold it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
pub struct SchemaReference {
    pub name: String,
    pub subject: String,
    pub version: u32,
}

/// The registry's answer to `GET /schemas/ids/<id>` and `GET /subjects/<s>/versions/<v>`.
#[derive(serde::Deserialize)]
struct Fetched {
    id: Option<u32>,
    #[serde(rename = "schemaType")]
    schema_type: Option<String>,
    schema: String,
    #[serde(default)]
    references: Vec<SchemaReference>,
    /// The subject's version that holds the schema: absent from `/schemas/ids/{id}`.
    #[serde(default)]
    version: Option<u32>,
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
            by_id: Mutex::new(HashMap::new()),
            by_version: Mutex::new(HashMap::new()),
            last_answer: Mutex::new(None),
        })
    }

    /// The last request sent and its outcome: when it was answered, or when it failed and why
    /// (an answer that isn't the registry's JSON among the failures). `None` before the first
    /// request: an id or a schema the client kept sends none.
    pub fn last_answer(&self) -> Option<SinkIncident> {
        self.last_answer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Records `r`'s outcome as the last answer, and returns it.
    fn noted<T>(&self, r: Result<T, RegistryError>) -> Result<T, RegistryError> {
        *self
            .last_answer
            .lock()
            .unwrap_or_else(PoisonError::into_inner) =
            Some(SinkIncident::now(r.as_ref().err().map(ToString::to_string)));
        r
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
        if let Some(id) = self
            .ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
        {
            return Ok(*id);
        }
        let body = match kind {
            SchemaType::Avro => serde_json::json!({ "schema": schema }),
            SchemaType::Protobuf => {
                serde_json::json!({ "schemaType": "PROTOBUF", "schema": schema })
            }
        }
        .to_string();
        let req = self
            .http
            .post(format!(
                "{}/subjects/{}/versions",
                self.url,
                path_segment(subject)
            ))
            .header("content-type", "application/vnd.schemaregistry.v1+json")
            .header("accept", "application/vnd.schemaregistry.v1+json")
            .body(body);
        let (status, text) = self.send(req, Ctx::Subject(subject), false).await?;
        let id = self
            .noted(
                serde_json::from_str::<Registered>(&text).map_err(|e| RegistryError::Failed {
                    subject: subject.to_owned(),
                    status,
                    message: format!("an answer without an id ({e})"),
                }),
            )?
            .id;
        self.ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, id);
        Ok(id)
    }

    /// The schema registered as `id` (kept once read).
    ///
    /// # Errors
    /// [`RegistryError`]: unreachable or failing (transient); refused, an id it doesn't hold
    /// among them (permanent).
    pub async fn schema(&self, id: u32) -> Result<RegisteredSchema, RegistryError> {
        if let Some(s) = self
            .by_id
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&id)
        {
            return Ok(s.clone());
        }
        let label = format!("schema id {id}");
        let f = self
            .get(&format!("/schemas/ids/{id}"), &label)
            .await?
            .ok_or(RegistryError::NoSchema { id })?;
        let s = registered(id, f, &label)?;
        self.by_id
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, s.clone());
        Ok(s)
    }

    /// The latest version of `subject`; `None` when the registry holds no such subject.
    ///
    /// # Errors
    /// [`RegistryError`], as [`Self::schema`].
    pub async fn latest(&self, subject: &str) -> Result<Option<RegisteredSchema>, RegistryError> {
        self.version(subject, "latest").await
    }

    /// The number of `subject`'s latest version; `None` when the registry holds no such subject
    /// (the console's table page).
    ///
    /// # Errors
    /// [`RegistryError`], as [`Self::schema`].
    pub async fn latest_version(&self, subject: &str) -> Result<Option<u32>, RegistryError> {
        let path = format!("/subjects/{}/versions/latest", path_segment(subject));
        Ok(self.get(&path, subject).await?.and_then(|f| f.version))
    }

    /// The subjects the registry holds (`GET /subjects`), sorted.
    ///
    /// # Errors
    /// [`RegistryError`], as [`Self::schema`]; an answer that isn't a list of names.
    pub async fn subjects(&self) -> Result<Vec<String>, RegistryError> {
        let what = "the subjects";
        let req = self
            .http
            .get(format!("{}/subjects", self.url))
            .header("accept", "application/vnd.schemaregistry.v1+json");
        let (status, text) = self.send(req, Ctx::Read(what), false).await?;
        let mut out: Vec<String> = self.noted(
            serde_json::from_str(&text).map_err(|e| not_a_registry(what, status, &e.to_string())),
        )?;
        out.sort();
        Ok(out)
    }

    /// The texts of `schema`'s references, and theirs, each by the name it is imported as. At
    /// most [`MAX_REFERENCES`] schemas are read, each (subject, version) once per client.
    ///
    /// # Errors
    /// [`RegistryError`], as [`Self::schema`]; a reference the registry doesn't hold, two
    /// imports of one name that are different schemas, or more than [`MAX_REFERENCES`] imports
    /// are refused.
    pub async fn references(
        &self,
        schema: &RegisteredSchema,
    ) -> Result<Vec<(String, String)>, RegistryError> {
        let refused = |r: &SchemaReference, message: String| RegistryError::References {
            id: schema.id,
            detail: format!("{}: {message}", r.name),
        };
        let mut out: Vec<(String, String)> = vec![];
        let mut seen: HashMap<String, (String, u32)> = HashMap::new();
        let mut todo: Vec<SchemaReference> = schema.references.clone();
        while let Some(r) = todo.pop() {
            match seen.get(&r.name) {
                Some((s, v)) if *s == r.subject && *v == r.version => continue,
                Some((s, v)) => {
                    return Err(refused(
                        &r,
                        format!(
                            "imported as both {s} version {v} and {} version {}",
                            r.subject, r.version
                        ),
                    ));
                }
                None => {}
            }
            if out.len() >= MAX_REFERENCES {
                return Err(refused(
                    &r,
                    format!("more than {MAX_REFERENCES} schemas are referenced"),
                ));
            }
            let s = self.pinned(&r).await?;
            seen.insert(r.name.clone(), (r.subject.clone(), r.version));
            todo.extend(s.references.iter().cloned());
            out.push((r.name, s.text));
        }
        Ok(out)
    }

    /// A reference's schema: a (subject, version) never changes, so it is read once.
    async fn pinned(&self, r: &SchemaReference) -> Result<RegisteredSchema, RegistryError> {
        let key = (r.subject.clone(), r.version);
        if let Some(s) = self
            .by_version
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
        {
            return Ok(s.clone());
        }
        let s = self
            .version(&r.subject, &r.version.to_string())
            .await?
            .ok_or_else(|| RegistryError::ReadRefused {
                what: format!("{} (subject {:?} version {})", r.name, r.subject, r.version),
                status: 404,
                message: "the registry holds no such version".into(),
            })?;
        self.by_version
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, s.clone());
        Ok(s)
    }

    async fn version(
        &self,
        subject: &str,
        version: &str,
    ) -> Result<Option<RegisteredSchema>, RegistryError> {
        let path = format!("/subjects/{}/versions/{version}", path_segment(subject));
        let Some(f) = self.get(&path, subject).await? else {
            return Ok(None);
        };
        let id = f.id.ok_or_else(|| not_a_registry(subject, 200, "no id"))?;
        registered(id, f, subject).map(Some)
    }

    /// `GET path`; `None` for a 404.
    async fn get(&self, path: &str, what: &str) -> Result<Option<Fetched>, RegistryError> {
        let req = self
            .http
            .get(format!("{}{path}", self.url))
            .header("accept", "application/vnd.schemaregistry.v1+json");
        let (status, text) = self.send(req, Ctx::Read(what), true).await?;
        if status == 404 {
            return Ok(None);
        }
        self.noted(
            serde_json::from_str::<Fetched>(&text)
                .map(Some)
                .map_err(|e| not_a_registry(what, status, &e.to_string())),
        )
    }

    /// Sends `req` with the registry's authentication, and maps what isn't a success to an error:
    /// the same for a registration and a read. A 2xx answers its status and body (and a 404 does
    /// when `not_found_ok`: the caller's rule). The outcome is the last answer.
    async fn send(
        &self,
        req: reqwest::RequestBuilder,
        ctx: Ctx<'_>,
        not_found_ok: bool,
    ) -> Result<(u16, String), RegistryError> {
        let r = self.request(req, ctx, not_found_ok).await;
        self.noted(r)
    }

    async fn request(
        &self,
        mut req: reqwest::RequestBuilder,
        ctx: Ctx<'_>,
        not_found_ok: bool,
    ) -> Result<(u16, String), RegistryError> {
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
        match status {
            200..=299 => Ok((status, text)),
            404 if not_found_ok => Ok((status, text)),
            // Busy, or a proxy's request timeout: the same request may pass later.
            408 | 429 => Err(ctx.failed(status, message())),
            300..=399 => {
                let location = answer_location
                    .as_deref()
                    .map_or_else(|| "nowhere".to_owned(), shown_location);
                Err(ctx.refused(
                    status,
                    format!(
                        "the registry answered with a redirect (to {location}); redirects aren't followed: set schema_registry.url to the registry's own address"
                    ),
                ))
            }
            400..=499 => Err(ctx.refused(status, message())),
            _ => Err(ctx.failed(status, message())),
        }
    }
}

/// What a request is for, to word its errors: a registration under a subject, or a read.
#[derive(Clone, Copy)]
enum Ctx<'a> {
    Subject(&'a str),
    Read(&'a str),
}

impl Ctx<'_> {
    fn refused(self, status: u16, message: String) -> RegistryError {
        match self {
            Self::Subject(s) => RegistryError::Refused {
                subject: s.to_owned(),
                status,
                message,
            },
            Self::Read(w) => RegistryError::ReadRefused {
                what: w.to_owned(),
                status,
                message,
            },
        }
    }

    fn failed(self, status: u16, message: String) -> RegistryError {
        match self {
            Self::Subject(s) => RegistryError::Failed {
                subject: s.to_owned(),
                status,
                message,
            },
            Self::Read(w) => RegistryError::ReadFailed {
                what: w.to_owned(),
                status,
                message,
            },
        }
    }
}

/// A read the registry answered (`status`, a 2xx) with something that isn't its JSON
/// (`detail`): no registry answers so, so the url is likely another server's. Permanent: a retry
/// gets the same answer.
fn not_a_registry(what: &str, status: u16, detail: &str) -> RegistryError {
    RegistryError::ReadRefused {
        what: what.to_owned(),
        status,
        message: format!(
            "an answer that isn't the registry's JSON; schema_registry.url may not be a schema \
             registry ({detail})"
        ),
    }
}

fn registered(id: u32, f: Fetched, what: &str) -> Result<RegisteredSchema, RegistryError> {
    let kind = match f.schema_type.as_deref() {
        None | Some("AVRO") => SchemaType::Avro,
        Some("PROTOBUF") => SchemaType::Protobuf,
        Some(other) => {
            return Err(RegistryError::ReadRefused {
                what: what.to_owned(),
                status: 200,
                message: format!("a {other} schema, neither Avro nor Protobuf"),
            });
        }
    };
    Ok(RegisteredSchema {
        id,
        kind,
        text: f.schema,
        references: f.references,
    })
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

    /// The Sink panel's "reached": a request answered, not an id kept; a failure with its error.
    #[tokio::test]
    async fn the_last_answer_is_a_request_s_not_a_kept_id_s() {
        let (url, _) = answering(200, r#"{"id":5}"#);
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        assert_eq!(r.last_answer(), None, "no request yet");
        r.register("t-value", SchemaType::Avro, "\"long\"")
            .await
            .unwrap();
        let first = r.last_answer().unwrap();
        assert_eq!(first.error, None);
        r.register("t-value", SchemaType::Avro, "\"long\"")
            .await
            .unwrap();
        assert_eq!(r.last_answer(), Some(first), "the kept id sent no request");
        let (url, _) = answering(500, r#"{"error_code":50001,"message":"store down"}"#);
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let e = r
            .register("t-value", SchemaType::Avro, "\"long\"")
            .await
            .unwrap_err();
        assert_eq!(r.last_answer().unwrap().error, Some(e.to_string()));
        // An answer that isn't the registry's JSON is a failure too.
        let (url, _) = answering(200, "<html>");
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        assert!(r.subjects().await.is_err());
        assert!(r.last_answer().unwrap().error.is_some());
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
            (408, "request timeout", true, "request timeout"),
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
        let url = format!("http://{}", data_avalanche_testkit::REFUSES);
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

    #[tokio::test]
    async fn a_schema_is_read_by_id_once() {
        let (url, requests) = answering(
            200,
            r#"{"schemaType":"PROTOBUF","schema":"syntax = \"proto3\";","references":[{"name":"a.proto","subject":"a","version":2}]}"#,
        );
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let s = r.schema(7).await.unwrap();
        assert_eq!(r.schema(7).await.unwrap(), s);
        assert_eq!((s.id, s.kind), (7, SchemaType::Protobuf));
        assert_eq!(
            s.references,
            [SchemaReference {
                name: "a.proto".into(),
                subject: "a".into(),
                version: 2
            }]
        );
        let req = requests.try_recv().unwrap();
        assert!(requests.try_recv().is_err(), "read once");
        assert_eq!(
            (req.method.as_str(), req.path.as_str()),
            ("GET", "/schemas/ids/7")
        );
        let (url, _) = answering(200, r#"{"schema":"\"long\""}"#);
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        assert_eq!(r.schema(8).await.unwrap().kind, SchemaType::Avro);
    }

    #[tokio::test]
    async fn the_latest_of_an_unknown_subject_is_none() {
        let (url, requests) =
            answering(404, r#"{"error_code":40401,"message":"Subject not found"}"#);
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        assert_eq!(r.latest("x-value").await, Ok(None));
        assert_eq!(
            requests.try_recv().unwrap().path,
            "/subjects/x-value/versions/latest"
        );
        let (url, _) = answering(
            200,
            r#"{"subject":"x-value","version":3,"id":12,"schema":"\"long\""}"#,
        );
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let s = r.latest("x-value").await.unwrap().unwrap();
        assert_eq!((s.id, s.text.as_str()), (12, "\"long\""));
    }

    /// The console's table page: a subject's latest version's number, and the subjects held.
    #[tokio::test]
    async fn a_subject_s_latest_version_and_the_subjects_are_read() {
        let (url, requests) = answering(
            200,
            r#"{"subject":"x-value","version":3,"id":12,"schema":"\"long\""}"#,
        );
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        assert_eq!(r.latest_version("x-value").await, Ok(Some(3)));
        assert_eq!(
            requests.try_recv().unwrap().path,
            "/subjects/x-value/versions/latest"
        );
        let (url, _) = answering(404, r#"{"error_code":40401,"message":"Subject not found"}"#);
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        assert_eq!(r.latest_version("x-value").await, Ok(None));
        let (url, requests) = answering(200, r#"["b-value","a-key","a-value"]"#);
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        assert_eq!(r.subjects().await.unwrap(), ["a-key", "a-value", "b-value"]);
        assert_eq!(requests.try_recv().unwrap().path, "/subjects");
        let (url, _) = answering(200, r#"{"not":"a list"}"#);
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        assert!(matches!(
            r.subjects().await,
            Err(RegistryError::ReadRefused { status: 200, .. })
        ));
    }

    #[tokio::test]
    async fn references_are_read_transitively() {
        let (url, requests) = fake_http(
            Box::new(|req| {
                match req.path.as_str() {
                "/subjects/a/versions/2" => (
                    200,
                    r#"{"id":21,"schemaType":"PROTOBUF","schema":"a","references":[{"name":"b.proto","subject":"b","version":1}]}"#.into(),
                ),
                "/subjects/b/versions/1" => {
                    (200, r#"{"id":22,"schemaType":"PROTOBUF","schema":"b"}"#.into())
                }
                other => (500, format!("unexpected {other}")),
            }
            }),
            None,
        );
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let top = RegisteredSchema {
            id: 20,
            kind: SchemaType::Protobuf,
            text: "top".into(),
            references: vec![SchemaReference {
                name: "a.proto".into(),
                subject: "a".into(),
                version: 2,
            }],
        };
        let mut refs = r.references(&top).await.unwrap();
        refs.sort();
        assert_eq!(
            refs,
            [
                ("a.proto".to_owned(), "a".to_owned()),
                ("b.proto".to_owned(), "b".to_owned())
            ]
        );
        assert_eq!(requests.try_iter().count(), 2, "each read once");
    }

    #[tokio::test]
    async fn an_id_the_registry_doesn_t_hold_is_no_schema() {
        let (url, _) = answering(404, r#"{"error_code":40403,"message":"Schema not found"}"#);
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let e = r.schema(7).await.unwrap_err();
        assert_eq!(e, RegistryError::NoSchema { id: 7 });
        assert!(!e.is_transient());
        assert_eq!(
            e.to_string(),
            "the schema registry holds no schema with id 7"
        );
    }

    #[tokio::test]
    async fn a_read_carries_basic_authentication_and_words_its_errors_as_a_read() {
        let (url, requests) = answering(403, r#"{"message":"no"}"#);
        let mut c = RegistryConfig::new(&url);
        c.auth = Some(BasicAuth {
            user: "sr".into(),
            password: "sr-secret".into(),
        });
        let r = SchemaRegistry::new(&c).unwrap();
        let e = r.schema(7).await.unwrap_err();
        let want = format!("Basic {}", STANDARD.encode("sr:sr-secret"));
        assert_eq!(
            requests.try_recv().unwrap().header("authorization"),
            Some(want.as_str())
        );
        assert_eq!(
            e.to_string(),
            "the schema registry refused schema id 7 (403): no"
        );
        assert!(!e.is_transient());
    }

    /// A read that times out at a proxy (408) is transient, as a 429 is; a 200 whose body isn't
    /// the registry's JSON is permanent: the url may not be a schema registry.
    #[tokio::test]
    async fn a_read_s_408_is_transient_and_an_unparseable_200_permanent() {
        let (url, _) = answering(408, "request timeout");
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let e = r.schema(7).await.unwrap_err();
        assert!(
            matches!(e, RegistryError::ReadFailed { status: 408, .. }),
            "{e:?}"
        );
        assert!(e.is_transient());
        let not_a_registry = "the schema registry refused schema id 7 (200): an answer that isn't \
                              the registry's JSON; schema_registry.url may not be a schema registry";
        for body in ["<html>hello</html>", r#"{"version":1}"#] {
            let (url, _) = answering(200, body);
            let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
            let e = r.schema(7).await.unwrap_err();
            assert!(!e.is_transient(), "{body}: {e}");
            assert!(e.to_string().starts_with(not_a_registry), "{body}: {e}");
            // Not kept: a registry that comes back is read.
            assert!(r.by_id.lock().unwrap().is_empty());
        }
        // A subject's version without its id, and a reference's body, the same.
        let (url, _) = answering(200, r#"{"schema":"\"long\""}"#);
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let e = r.latest("x-value").await.unwrap_err();
        assert!(
            matches!(e, RegistryError::ReadRefused { status: 200, .. }),
            "{e:?}"
        );
        let (url, _) = answering(200, "<html/>");
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let e = r
            .references(&top(vec![reference("a.proto", "a", 1)]))
            .await
            .unwrap_err();
        assert!(
            matches!(e, RegistryError::ReadRefused { status: 200, .. }),
            "{e:?}"
        );
        assert!(!e.is_transient());
    }

    #[tokio::test]
    async fn a_redirect_on_a_read_is_the_redirect_refusal() {
        let (url, _) = answering(302, "see https://user:pw@elsewhere.example/x?token=1");
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let e = r.schema(7).await.unwrap_err();
        assert!(
            matches!(e, RegistryError::ReadRefused { status: 302, .. }),
            "{e:?}"
        );
        let text = e.to_string();
        assert!(text.contains("redirects aren't followed"), "{text}");
        assert!(!text.contains("pw") && !text.contains("token"), "{text}");
        assert!(!e.is_transient());
    }

    fn reference(name: &str, subject: &str, version: u32) -> SchemaReference {
        SchemaReference {
            name: name.into(),
            subject: subject.into(),
            version,
        }
    }

    fn top(references: Vec<SchemaReference>) -> RegisteredSchema {
        RegisteredSchema {
            id: 1,
            kind: SchemaType::Protobuf,
            text: "top".into(),
            references,
        }
    }

    #[tokio::test]
    async fn a_reference_cycle_ends_and_each_is_read_once() {
        let (url, requests) = fake_http(
            Box::new(|req| {
                match req.path.as_str() {
                "/subjects/a/versions/1" => (
                    200,
                    r#"{"id":2,"schemaType":"PROTOBUF","schema":"a","references":[{"name":"b.proto","subject":"b","version":1}]}"#.into(),
                ),
                "/subjects/b/versions/1" => (
                    200,
                    r#"{"id":3,"schemaType":"PROTOBUF","schema":"b","references":[{"name":"a.proto","subject":"a","version":1}]}"#.into(),
                ),
                other => (500, format!("unexpected {other}")),
            }
            }),
            None,
        );
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let t = top(vec![reference("a.proto", "a", 1)]);
        let mut refs = r.references(&t).await.unwrap();
        refs.sort();
        assert_eq!(
            refs,
            [
                ("a.proto".to_owned(), "a".to_owned()),
                ("b.proto".to_owned(), "b".to_owned())
            ]
        );
        assert_eq!(requests.try_iter().count(), 2);
        // A second call reads nothing: a version never changes.
        assert_eq!(r.references(&t).await.unwrap().len(), 2);
        assert_eq!(requests.try_iter().count(), 0, "kept by (subject, version)");
    }

    #[tokio::test]
    async fn one_import_name_for_two_schemas_is_refused() {
        let (url, _) = answering(200, r#"{"id":2,"schema":"x"}"#);
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let t = top(vec![
            reference("a.proto", "a", 1),
            reference("a.proto", "b", 1),
        ]);
        let e = r.references(&t).await.unwrap_err();
        assert!(
            matches!(e, RegistryError::References { id: 1, .. }),
            "{e:?}"
        );
        assert!(e.to_string().contains("imported as both"), "{e}");
        assert!(!e.is_transient());
    }

    #[tokio::test]
    async fn references_are_capped() {
        let (url, _requests) = answering(200, r#"{"id":2,"schema":"x"}"#);
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let many = (0..=MAX_REFERENCES)
            .map(|i| reference(&format!("{i}.proto"), &format!("s{i}"), 1))
            .collect();
        let e = r.references(&top(many)).await.unwrap_err();
        assert!(
            matches!(e, RegistryError::References { id: 1, .. }),
            "{e:?}"
        );
        assert!(e.to_string().contains("more than 256"), "{e}");
        assert!(!e.is_transient());
    }

    #[tokio::test]
    async fn a_reference_the_registry_doesn_t_hold_is_a_permanent_read_refusal() {
        let (url, _requests) = answering(404, r#"{"message":"Version not found"}"#);
        let r = SchemaRegistry::new(&RegistryConfig::new(&url)).unwrap();
        let e = r
            .references(&top(vec![reference("a.proto", "a", 2)]))
            .await
            .unwrap_err();
        assert!(
            matches!(e, RegistryError::ReadRefused { status: 404, .. }),
            "{e:?}"
        );
        assert!(e.to_string().contains("a.proto"), "{e}");
        assert!(!e.is_transient());
    }
}
