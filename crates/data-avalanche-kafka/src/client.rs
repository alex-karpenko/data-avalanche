//! What any Kafka client of data-avalanche connects with (the config's `KafkaClient`): the
//! brokers, the security, the extra librdkafka properties. The sink's producer and markers
//! reader and the source's consumer use it (D-M20c.18).

use std::collections::BTreeMap;
use std::fmt;

use rdkafka::config::ClientConfig;

/// The text only data-avalanche's own topics' names have (the markers topic's,
/// `<prefix>._data_avalanche_markers`): a table's topic never has it (D-M20c.18), so no
/// table's topic is a markers topic, and a source never reads a markers topic as a table's.
pub const RESERVED: &str = "_data_avalanche_";

/// `security_protocol`. The default is SASL over TLS (D-M20c.14).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Security {
    Plaintext,
    Ssl,
    SaslPlaintext,
    #[default]
    SaslSsl,
}

impl Security {
    fn as_str(self) -> &'static str {
        match self {
            Self::Plaintext => "plaintext",
            Self::Ssl => "ssl",
            Self::SaslPlaintext => "sasl_plaintext",
            Self::SaslSsl => "sasl_ssl",
        }
    }

    fn uses_tls(self) -> bool {
        matches!(self, Self::Ssl | Self::SaslSsl)
    }
}

/// `sasl.mechanism`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaslMechanism {
    Plain,
    ScramSha256,
    ScramSha512,
}

impl SaslMechanism {
    fn as_str(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
        }
    }
}

/// The SASL user and password (resolved: inline, or read from a credentials file).
#[derive(Clone, PartialEq, Eq)]
pub struct Sasl {
    pub mechanism: SaslMechanism,
    pub user: String,
    pub password: String,
}

impl fmt::Debug for Sasl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sasl")
            .field("mechanism", &self.mechanism)
            .field("user", &self.user)
            .field("password", &"••••••")
            .finish()
    }
}

/// The TLS material, as PEM text. Without `ca` the system's roots are probed for.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct Tls {
    pub ca: Option<String>,
    pub cert: Option<String>,
    pub key: Option<String>,
}

impl fmt::Debug for Tls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tls")
            .field("ca", &self.ca.is_some())
            .field("cert", &self.cert.is_some())
            .field("key", &self.key.as_ref().map(|_| "••••••"))
            .finish()
    }
}

/// A Kafka cluster's address and how to authenticate to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaClient {
    /// `host:port` each.
    pub brokers: Vec<String>,
    pub security: Security,
    pub sasl: Option<Sasl>,
    pub tls: Tls,
    /// More librdkafka settings; config V-150 refuses the ones the clients set themselves.
    pub properties: BTreeMap<String, String>,
}

impl KafkaClient {
    /// The config's client (`sink.kafka` or `source.kafka`'s leaves), its secrets exposed.
    pub fn from_config(c: &data_avalanche_config::KafkaClient) -> Self {
        use data_avalanche_config::{KafkaSecurity, SaslMechanism as M};
        let pem =
            |p: &Option<data_avalanche_config::Pem>| p.as_ref().map(|p| p.text.expose().to_owned());
        Self {
            brokers: c.brokers.iter().map(ToString::to_string).collect(),
            security: match c.security_protocol {
                KafkaSecurity::Plaintext => Security::Plaintext,
                KafkaSecurity::Ssl => Security::Ssl,
                KafkaSecurity::SaslPlaintext => Security::SaslPlaintext,
                KafkaSecurity::SaslSsl => Security::SaslSsl,
            },
            sasl: c.sasl.as_ref().map(|s| Sasl {
                mechanism: match s.mechanism {
                    M::Plain => SaslMechanism::Plain,
                    M::ScramSha256 => SaslMechanism::ScramSha256,
                    M::ScramSha512 => SaslMechanism::ScramSha512,
                },
                user: s.credentials.user().to_owned(),
                password: s.credentials.password().expose().to_owned(),
            }),
            tls: Tls {
                ca: pem(&c.tls.ca),
                cert: pem(&c.tls.cert),
                key: pem(&c.tls.key),
            },
            properties: c.properties.clone(),
        }
    }

    /// The defaults: SASL over TLS, no credentials yet, the system's roots.
    pub fn new(brokers: Vec<String>) -> Self {
        Self {
            brokers,
            security: Security::default(),
            sasl: None,
            tls: Tls::default(),
            properties: BTreeMap::new(),
        }
    }

    /// The librdkafka settings: the properties, then the brokers and the security (set last, so
    /// no property overrides them).
    pub fn config(&self) -> ClientConfig {
        let mut c = ClientConfig::new();
        for (k, v) in &self.properties {
            c.set(k, v);
        }
        c.set("bootstrap.servers", self.brokers.join(","))
            .set("security.protocol", self.security.as_str());
        if let Some(sasl) = &self.sasl {
            c.set("sasl.mechanism", sasl.mechanism.as_str())
                .set("sasl.username", &sasl.user)
                .set("sasl.password", &sasl.password);
        }
        if self.security.uses_tls() {
            match &self.tls.ca {
                Some(ca) => c.set("ssl.ca.pem", ca),
                // librdkafka's own OpenSSL (vendored) has no default store: look for the
                // system's roots where the distributions keep them.
                None => c.set("ssl.ca.location", "probe"),
            };
            if let Some(cert) = &self.tls.cert {
                c.set("ssl.certificate.pem", cert);
            }
            if let Some(key) = &self.tls.key {
                c.set("ssl.key.pem", key);
            }
        }
        c
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// M21b: the config's client, here a `source.kafka` block, becomes the client's settings
    /// whole: the brokers in order, the protocol, SASL, the TLS PEMs and the properties.
    #[test]
    fn from_config_takes_every_setting() {
        let yaml = r#"
config_version: 1
globals: { state: { bucket: app-state } }
pipelines:
  p:
    id: p
    source:
      type: kafka
      kafka:
        brokers: ["k2:9093", "k1:9092"]
        prefix: dbz
        sasl: { mechanism: scram-sha-256, user: cdc, password: pw }
        tls: { ca: "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n" }
        properties: { client.id: cdc }
    tables: { include: [public.*] }
    sink: { type: delta, bucket: lake }
"#;
        let c = data_avalanche_config::load_str(
            yaml,
            &BTreeMap::new(),
            &data_avalanche_config::FingerprintKey::from_bytes([1; 32]),
        )
        .unwrap_or_else(|r| panic!("{r:?}"))
        .config;
        let source = c.pipelines["p"].source.kafka.clone().unwrap();
        let k = KafkaClient::from_config(&source.client);
        assert_eq!(k.brokers, ["k2:9093", "k1:9092"]);
        assert_eq!(k.security, Security::SaslSsl);
        let sasl = k.sasl.as_ref().unwrap();
        assert_eq!(
            (sasl.mechanism, sasl.user.as_str(), sasl.password.as_str()),
            (SaslMechanism::ScramSha256, "cdc", "pw")
        );
        assert!(
            k.tls
                .ca
                .as_deref()
                .is_some_and(|ca| ca.contains("BEGIN CERTIFICATE"))
        );
        assert_eq!((k.tls.cert.as_deref(), k.tls.key.as_deref()), (None, None));
        assert_eq!(k.properties["client.id"], "cdc");
    }

    #[test]
    fn the_default_is_sasl_over_tls_with_the_system_s_roots() {
        let mut c = KafkaClient::new(vec!["k1:9092".into(), "k2:9092".into()]);
        c.properties.insert("client.id".into(), "cdc".into());
        c.properties
            .insert("bootstrap.servers".into(), "elsewhere:1".into());
        let cfg = c.config();
        assert_eq!(cfg.get("bootstrap.servers"), Some("k1:9092,k2:9092"));
        assert_eq!(cfg.get("security.protocol"), Some("sasl_ssl"));
        assert_eq!(cfg.get("ssl.ca.location"), Some("probe"));
        assert_eq!(cfg.get("client.id"), Some("cdc"));
    }

    #[test]
    fn sasl_and_tls_become_librdkafka_settings() {
        let mut c = KafkaClient::new(vec!["k:9093".into()]);
        c.sasl = Some(Sasl {
            mechanism: SaslMechanism::ScramSha512,
            user: "cdc".into(),
            password: "pw".into(),
        });
        let cfg = c.config();
        assert_eq!(cfg.get("sasl.mechanism"), Some("SCRAM-SHA-512"));
        assert_eq!(cfg.get("sasl.username"), Some("cdc"));
        assert_eq!(cfg.get("sasl.password"), Some("pw"));
        c.security = Security::Ssl;
        c.sasl = None;
        c.tls = Tls {
            ca: Some("CA".into()),
            cert: Some("CERT".into()),
            key: Some("KEY".into()),
        };
        let cfg = c.config();
        assert_eq!(cfg.get("security.protocol"), Some("ssl"));
        assert_eq!(cfg.get("ssl.ca.pem"), Some("CA"));
        assert_eq!(cfg.get("ssl.certificate.pem"), Some("CERT"));
        assert_eq!(cfg.get("ssl.key.pem"), Some("KEY"));
        assert_eq!(cfg.get("ssl.ca.location"), None);
        assert_eq!(cfg.get("sasl.mechanism"), None);
        c.security = Security::Plaintext;
        let cfg = c.config();
        assert_eq!(cfg.get("security.protocol"), Some("plaintext"));
        assert_eq!(cfg.get("ssl.ca.pem"), None, "no TLS, no TLS settings");
    }

    #[test]
    fn secrets_stay_out_of_debug() {
        let mut c = KafkaClient::new(vec!["k:9093".into()]);
        c.sasl = Some(Sasl {
            mechanism: SaslMechanism::Plain,
            user: "cdc".into(),
            password: "hunter2".into(),
        });
        c.tls.key = Some("-----BEGIN PRIVATE KEY-----".into());
        let shown = format!("{c:?}");
        assert!(
            !shown.contains("hunter2") && !shown.contains("PRIVATE"),
            "{shown}"
        );
    }
}
