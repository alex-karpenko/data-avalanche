//! The configuration reference's prose (M11b): one line per key of [`crate::config_keys`], with
//! its default. The key's type, value rule and mutability come from the model itself; this table
//! carries what the model can't — what the key means — and is tied to the model by tests: every
//! key has exactly one row, in the model's order, and every default stated as a value is the one
//! the resolved config applies.

use serde::Serialize;

/// A key's default, as the reference states it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "text")]
pub enum DocDefault {
    /// No default: absent means off (a key a rule requires is a `Note` starting `required`).
    None,
    /// The value the resolved config applies, spelled as it would be written.
    Value(&'static str),
    /// A default said in words: `required …` for a key a rule requires (always, or in the case
    /// named), one that depends on other keys, or one that the resolved config holds as the
    /// block's absence (`tls: null` for `tls.enabled: false`).
    Note(&'static str),
}

/// The reference's row for one key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct FieldDoc {
    /// The key's path, as [`crate::Key::path`] spells it.
    pub path: &'static str,
    pub default: DocDefault,
    /// One or two sentences: what the key does, and the constraint an operator meets first.
    pub doc: &'static str,
}

use DocDefault::{None as Absent, Note, Value};

const fn f(path: &'static str, default: DocDefault, doc: &'static str) -> FieldDoc {
    FieldDoc { path, default, doc }
}

/// One row per key, in [`crate::config_keys`]'s order.
pub const FIELD_DOCS: &[FieldDoc] = &[
    f(
        "config_version",
        Note("required"),
        "The file's format version. Required; the only version is `1`.",
    ),
    // ---- globals (config §6) ----
    f(
        "globals.cloud",
        Value("aws"),
        "The object-storage provider for every bucket in the file. Credentials come from the provider's default chain (instance role, workload identity, environment); the file holds none. On `azure` every `bucket` is a container.",
    ),
    f(
        "globals.state.bucket",
        Note("required"),
        "The bucket of the cluster's own state: the anchor, config generations, membership and the pipelines' leases.",
    ),
    f(
        "globals.state.prefix",
        Value(""),
        "The key prefix of the cluster's state under `bucket`; empty is the bucket's root.",
    ),
    f(
        "globals.api.address",
        Value("0.0.0.0:8080"),
        "Where the management API, `/metrics` and the health probes listen.",
    ),
    f(
        "globals.api.advertise_url",
        Note("derived"),
        "Where the other nodes reach this node's API (`https://cdc-0.cdc.ns.svc:8080`), for a console page served by another node. Derived: `https` with `tls`, else `http`; `address`'s host, or the gossip's `advertise_addr` when it listens on all addresses; `address`'s port. With TLS, write a name the certificate covers. A host and port only, at most 255 characters (V-138).",
    ),
    f(
        "globals.api.auth",
        Value("none"),
        "How the API authenticates a caller: `none` (open), `basic` (one user, `admin`), or a bearer JWT (`jwt`, `oauth2`) whose roles map through `role_mapping`. The health probes and `/metrics` never ask.",
    ),
    f(
        "globals.api.user",
        Note("required with auth basic, without credentials_file"),
        "The user for `auth: basic`, or give `credentials_file`.",
    ),
    f(
        "globals.api.password",
        Note("required with auth basic, without credentials_file"),
        "The password for `auth: basic`; write it as `${VAR}`.",
    ),
    f(
        "globals.api.credentials_file",
        Note("required with auth basic, without user and password"),
        "A JSON file `{\"user\": …, \"password\": …}` in place of `user` and `password`; replace its contents and reload to rotate them.",
    ),
    f(
        "globals.api.jwt.issuer",
        Note("required with api.auth jwt"),
        "The `iss` a token must carry (`auth: jwt`).",
    ),
    f(
        "globals.api.jwt.audience",
        Absent,
        "The `aud` a token must carry, when set.",
    ),
    f(
        "globals.api.jwt.jwks_url",
        Note("required with api.auth jwt"),
        "Where the API fetches the issuer's signing keys.",
    ),
    f(
        "globals.api.jwt.roles_claim",
        Value("roles"),
        "The claim, a dotted JSON path, that holds the caller's roles.",
    ),
    f(
        "globals.api.oauth2.issuer",
        Note("required with api.auth oauth2"),
        "The `iss` a token must carry (`auth: oauth2`).",
    ),
    f(
        "globals.api.oauth2.audience",
        Absent,
        "The `aud` a token must carry, when set.",
    ),
    f(
        "globals.api.oauth2.jwks_url",
        Note("required with api.auth oauth2, without discovery_url"),
        "Where the API fetches the signing keys; optional when `discovery_url` is set.",
    ),
    f(
        "globals.api.oauth2.discovery_url",
        Note("required with api.auth oauth2, without jwks_url"),
        "The issuer's OpenID discovery document, which names its keys.",
    ),
    f(
        "globals.api.oauth2.roles_claim",
        Value("roles"),
        "The claim, a dotted JSON path, that holds the caller's roles.",
    ),
    f(
        "globals.api.oauth2.client_id",
        Note("required with client_secret, scopes, or the console under api.auth oauth2"),
        "The web console's client at the identity provider, for its sign-in (authorization code with PKCE). Token verification doesn't use it. Needed for the console under `oauth2` (V-136).",
    ),
    f(
        "globals.api.oauth2.client_secret",
        Absent,
        "The console client's secret, only for a client the provider registered as confidential. A secret; needs `client_id` (V-133).",
    ),
    f(
        "globals.api.oauth2.scopes",
        Note("openid, profile"),
        "The scopes the console's sign-in asks for. Needs `client_id` (V-133).",
    ),
    f(
        "globals.api.oauth2.idp_name",
        Note("the issuer's host name"),
        "The provider's name on the console's sign-in page (`Continue with Company SSO`).",
    ),
    f(
        "globals.api.role_mapping.*",
        Note("each role maps to itself"),
        "Maps the local roles `viewer`, `operator` and `admin` to the IdP's role names; a caller gets the highest role any of its roles maps to.",
    ),
    f(
        "globals.api.tls.enabled",
        Note("false"),
        "Serve the API over TLS. Off when a proxy in front terminates TLS.",
    ),
    f(
        "globals.api.tls.cert",
        Note("required with enabled"),
        "The server certificate: a path, inline PEM, or `${VAR}`. Required with `enabled`.",
    ),
    f(
        "globals.api.tls.key",
        Note("required with enabled"),
        "The certificate's private key: a path, inline PEM, or `${VAR}`. Required with `enabled`.",
    ),
    f(
        "globals.log.level",
        Value("info"),
        "The log filter: a level (`info`) or `tracing` directives (`info,data_avalanche_sink_delta=debug`). The `--log-level` flag overrides it.",
    ),
    f(
        "globals.log.format",
        Value("json"),
        "The log format on stderr: `json`, `compact` or `pretty`. The `--log-format` flag overrides it.",
    ),
    f(
        "globals.cluster.tokens",
        Value("128"),
        "Virtual nodes per node on the hash ring. The first node pins it in the cluster's state; a node with another value refuses to start.",
    ),
    f(
        "globals.cluster.lock_backend",
        Value("storage"),
        "What arbitrates a pipeline's lease: `storage`, a compare-and-swap object in `globals.state`. `kubernetes` is reserved and refused in v1.",
    ),
    f(
        "globals.cluster.lease_duration",
        Value("15s"),
        "How long a pipeline's lease lasts without a renewal: the longest a dead node's pipelines wait for another node. Pinned cluster-wide.",
    ),
    f(
        "globals.cluster.lease_renewal_interval",
        Value("5s"),
        "How often the holder renews its leases; above zero, and at most a third of `lease_duration`.",
    ),
    f(
        "globals.cluster.lease_safety_margin",
        Value("0.15"),
        "The share of `lease_duration` a holder keeps in hand: it stops writing before the lease could lapse. From 0 to 0.5; outside 0.05 to 0.30 warns.",
    ),
    f(
        "globals.cluster.rebalance_stabilization",
        Value("15s"),
        "How long membership must stay unchanged before pipelines move to a joined node. A dead node's pipelines don't wait for it.",
    ),
    f(
        "globals.cluster.max_concurrent_handoffs",
        Value("2"),
        "How many pipelines a node drains at once when it hands them off.",
    ),
    f(
        "globals.cluster.max_concurrent_takeovers",
        Value("4"),
        "How many pipelines a node starts at once when it takes over a dead node's.",
    ),
    f(
        "globals.cluster.drain_timeout",
        Value("60s"),
        "The longest a graceful hand-off may take (flush, commit, checkpoint, release) before the next owner replays from the last checkpoint instead.",
    ),
    f(
        "globals.cluster.discovery",
        Value("static"),
        "How a node finds its peers: `static` from `memberlist.join_members`, `dns` from `discovery_dns_name`.",
    ),
    f(
        "globals.cluster.discovery_dns_name",
        Note("required with discovery dns"),
        "The name whose addresses are the peers (a Kubernetes headless Service). Required with `discovery: dns`.",
    ),
    f(
        "globals.cluster.memberlist.join_members",
        Value("[]"),
        "Peers to join, as `host:port` of their advertised addresses. Empty, with no discovery, is a single node.",
    ),
    f(
        "globals.cluster.memberlist.node_name",
        Note("the host name"),
        "The node's stable identity on the ring. On Kubernetes, the StatefulSet pod's name (`${POD_NAME}`).",
    ),
    f(
        "globals.cluster.memberlist.advertise_addr",
        Note("the bind address, or the first private IP"),
        "The address peers reach this node at. On Kubernetes, `${POD_IP}`.",
    ),
    f(
        "globals.cluster.memberlist.advertise_port",
        Value("7946"),
        "The port peers reach this node at.",
    ),
    f(
        "globals.cluster.memberlist.bind_addr",
        Value("[0.0.0.0]"),
        "The addresses the gossip listens on.",
    ),
    f(
        "globals.cluster.memberlist.bind_port",
        Value("7946"),
        "The UDP port the gossip listens on.",
    ),
    f(
        "globals.cluster.memberlist.gossip_interval",
        Value("200ms"),
        "How often a node sends its pending membership updates.",
    ),
    f(
        "globals.cluster.memberlist.gossip_nodes",
        Value("3"),
        "How many peers each round of updates goes to.",
    ),
    f(
        "globals.cluster.memberlist.probe_interval",
        Value("1s"),
        "How often a node probes a peer. A suspect is declared down after `4 · max(1, log10 n)` probe intervals.",
    ),
    f(
        "globals.cluster.memberlist.probe_timeout",
        Value("500ms"),
        "How long a probe waits before asking other peers to probe; below `probe_interval`.",
    ),
    f(
        "globals.cluster.memberlist.push_pull_interval",
        Value("30s"),
        "How often a node exchanges its full member list with a peer, so a healed partition rejoins.",
    ),
    f(
        "globals.cluster.memberlist.retransmit_factor",
        Value("4"),
        "How many times an update is resent, times `ceil(log10(n + 1))` for `n` members.",
    ),
    f(
        "globals.tracing.otlp_endpoint",
        Absent,
        "The OTLP/HTTP collector's base URL (`http://otel-collector:4318`); spans go to `<endpoint>/v1/traces`. Absent turns tracing off.",
    ),
    f(
        "globals.tracing.sample_ratio",
        Note("0.05 with an endpoint, else 0"),
        "The share of flushes traced, from 0 to 1.",
    ),
    f(
        "globals.tracing.headers.*",
        Note("none"),
        "Headers sent with each export, a map of name to value: a hosted collector's token or API key (`authorization: Bearer ${OTLP_TOKEN}`). The values are secrets (V-126).",
    ),
    f(
        "globals.azure.account_name",
        Note("from the credential chain"),
        "The Azure storage account of every container (`cloud: azure`).",
    ),
    f(
        "globals.console.enabled",
        Value("false"),
        "Serves the web console under `/ui/` on the API's listener. A reload turns it on or off.",
    ),
    f(
        "globals.console.session_key",
        Note("required with enabled and api.auth basic or oauth2"),
        "Encrypts and signs the console's session cookie: at least 32 bytes, the same on every node, set through `${ENV}` and never kept in object storage (V-128). Required with the console on under `basic` or `oauth2` (V-135); a change signs everyone out.",
    ),
    f(
        "globals.console.public_url",
        Note("required with enabled and api.auth oauth2"),
        "The console's origin as people reach it (`https://cdc.example.com`), for the OAuth2 redirect URI (`<public_url>/ui/…`): the console is served at the root of its host, under no path prefix. Absolute `http(s)` URL, no user information (`user@`), path (a trailing `/` aside), query or fragment (V-129). Required with the console on under `oauth2` (V-136).",
    ),
    f(
        "globals.console.session_ttl",
        Value("8h"),
        "How long a session lasts after sign-in, however it is used, from 5 minutes to 7 days (V-132). With `oauth2`, never past the token's expiry unless the provider refreshes it.",
    ),
    f(
        "globals.console.username_claim",
        Value("preferred_username"),
        "The token claim shown and recorded as the person's name (`jwt`, `oauth2`); `sub` when the token lacks it.",
    ),
    f(
        "globals.console.history.retention",
        Value("24h"),
        "How long each node keeps the built-in chart history in `globals.state`, from 1 hour to 30 days (V-132). Older ranges come from `prometheus`.",
    ),
    f(
        "globals.console.events.retention",
        Value("30d"),
        "How long the cluster's events and audit trail are kept in `globals.state`, from 1 to 400 days (V-132).",
    ),
    f(
        "globals.console.prometheus.url",
        Note("required in the block"),
        "Where chart ranges older than the built-in history come from: Prometheus's base URL, http or https (V-130). Required once the `prometheus` block is given (V-137); without the block, the console uses its built-in history only.",
    ),
    f(
        "globals.console.prometheus.basic.user",
        Note("required in the block"),
        "Basic authentication's user; exclusive with `bearer_token` (V-131). Required in `basic` (V-137).",
    ),
    f(
        "globals.console.prometheus.basic.password",
        Note("required in the block"),
        "Basic authentication's password, a secret. Required in `basic` (V-137).",
    ),
    f(
        "globals.console.prometheus.bearer_token",
        Absent,
        "A bearer token, a secret; exclusive with `basic` (V-131).",
    ),
    f(
        "globals.console.prometheus.headers.*",
        Note("none"),
        "Headers sent with every query, a map of name to value (a tenant header). The values are secrets (V-126).",
    ),
    f(
        "globals.console.prometheus.tls.ca",
        Note("the system's roots"),
        "The CA certificates the Prometheus server's certificate is checked against.",
    ),
    f(
        "globals.console.prometheus.extra_labels.*",
        Note("none"),
        "Label matchers added to every query (`cluster: prod-eu`), for labels a collector adds or renames. Prometheus label names, not starting with `__` (V-131).",
    ),
    f(
        "globals.console.prometheus.timeout",
        Note("5s"),
        "How long one query may take.",
    ),
    f(
        "globals.console.attention.lag_rising_over",
        Value("5m"),
        "A pipeline over its `lag_target` needs attention when its lag is higher now than this long ago; 1 minute to 1 hour (V-139).",
    ),
    f(
        "globals.console.attention.wal_share",
        Value("0.5"),
        "A PostgreSQL slot needs attention when the WAL it holds passes this share of the server's `max_slot_wal_keep_size`; over 0, at most 1 (V-139). Exported as `data_avalanche_wal_lag_threshold_bytes`.",
    ),
    f(
        "globals.console.attention.wal_without_limit",
        Value("16GiB"),
        "The same, for a server that sets no `max_slot_wal_keep_size`; at least `64MiB` (V-139).",
    ),
    f(
        "globals.console.attention.paused_for",
        Value("1h"),
        "A pipeline a person paused or stopped this long ago needs attention; 1 minute to 7 days (V-139).",
    ),
    f(
        "globals.console.attention.failed_jobs_within",
        Value("24h"),
        "A snapshot job that failed this recently needs attention; 1 hour to 30 days (V-139).",
    ),
    f(
        "globals.console.attention.lease_losses_within",
        Value("1h"),
        "A lease lost or taken over this recently needs attention; 1 minute to 24 hours (V-139).",
    ),
    f(
        "globals.console.attention.unheld_for",
        Value("30s"),
        "A lease with no holder, or one that stopped renewing, for this long needs attention; 5 seconds to 10 minutes (V-139).",
    ),
    f(
        "globals.console.attention.removal_pending_for",
        Value("2m"),
        "A removed pipeline whose teardown is still pending this long needs attention; 30 seconds to 1 hour (V-139).",
    ),
    f(
        "globals.sink.delta.merge_concurrency",
        Value("auto"),
        "How many Delta MERGEs this node runs at once, across all its pipelines: `auto`, as many as half the node's memory limit holds (its cgroup limit, else its RAM), each MERGE counted at three times its table's size on storage, a MERGE larger than that alone; a number from 1 to 1024 (V-141); or `off`, no limit. When the node's memory can't be read, `auto` is no limit and the node warns at start. A waiting MERGE is counted in `data_avalanche_sink_merge_wait_seconds_total`. A reload applies it.",
    ),
    // ---- a pipeline (config §9) ----
    f(
        "pipelines.*.id",
        Note("required"),
        "The pipeline's immutable identity: its state, its default prefixes and its lease are keyed by it. Changing it removes the pipeline and adds a new one. Lowercase letters, digits, `_` and `-`, at most 63.",
    ),
    f(
        "pipelines.*.source.type",
        Value("postgres"),
        "The source engine: `postgres`, `mysql` (MySQL and MariaDB), or `kafka` (change topics: Debezium's, or another pipeline's Kafka sink).",
    ),
    f(
        "pipelines.*.source.host",
        Note("required; not with type kafka"),
        "The source server's host name or address. Not with `type: kafka`, which reads `kafka.brokers`.",
    ),
    f(
        "pipelines.*.source.port",
        Note("5432 for PostgreSQL, 3306 for MySQL"),
        "The source server's port.",
    ),
    f(
        "pipelines.*.source.db",
        Note("required; not with type kafka"),
        "The one database the pipeline replicates. PostgreSQL table patterns are `schema.table` within it; MySQL's are bare table names.",
    ),
    f(
        "pipelines.*.source.user",
        Note("required without credentials_file; not with type kafka"),
        "The replication user, or give `credentials_file`.",
    ),
    f(
        "pipelines.*.source.password",
        Note("required without credentials_file; not with type kafka"),
        "The user's password; write it as `${VAR}`. Read again at every reconnect.",
    ),
    f(
        "pipelines.*.source.credentials_file",
        Note("required without user and password; not with type kafka"),
        "A JSON file `{\"user\": …, \"password\": …}` in place of `user` and `password`; replace its contents and reload to rotate them.",
    ),
    f(
        "pipelines.*.source.ssl_mode",
        Value("require"),
        "TLS to the source: `disable`, `allow`, `prefer`, `require`, `verify-ca` or `verify-full`. `allow` isn't valid for MySQL, and there `verify-ca` checks the host name too, as `verify-full` does (V-124).",
    ),
    f(
        "pipelines.*.source.ssl_cert",
        Absent,
        "A client certificate for the source: a path, inline PEM, or `${VAR}`.",
    ),
    f(
        "pipelines.*.source.ssl_key",
        Absent,
        "The client certificate's key: a path, inline PEM, or `${VAR}`.",
    ),
    f(
        "pipelines.*.source.ssl_ca",
        Absent,
        "The CA that signed the source's certificate, for `verify-ca` and `verify-full`.",
    ),
    f(
        "pipelines.*.source.timeouts.connect",
        Value("10s"),
        "The longest a connection may take to set up: TCP, TLS and authentication.",
    ),
    f(
        "pipelines.*.source.timeouts.command",
        Value("30s"),
        "The longest a catalog query or command may take.",
    ),
    f(
        "pipelines.*.source.timeouts.snapshot",
        Value("6h"),
        "The longest one table's snapshot may take; at least `10s`.",
    ),
    f(
        "pipelines.*.source.toast_strategy",
        Value("carry_forward"),
        "PostgreSQL: an UPDATE that leaves a large (TOAST) column out keeps its last value (`carry_forward`) or reads the row again (`re_query`).",
    ),
    f(
        "pipelines.*.source.postgres.publication",
        Note("required with source.type postgres"),
        "The publication the pipeline creates and keeps in step with its tables. Unique per database across pipelines; case-sensitive.",
    ),
    f(
        "pipelines.*.source.postgres.slot",
        Note("required with source.type postgres"),
        "The logical replication slot. Lowercase letters, digits and `_`; unique per server (host and port) across pipelines.",
    ),
    f(
        "pipelines.*.source.postgres.auto_cleanup",
        Value("true"),
        "Drop the slot and the publication when the pipeline is removed or its `id` changes.",
    ),
    f(
        "pipelines.*.source.postgres.heartbeat",
        Value("60s"),
        "How often the pipeline confirms its position to the server; a stream silent for three heartbeats, while the heartbeat's reads of the slot fail or find no reader, is reconnected.",
    ),
    f(
        "pipelines.*.source.postgres.slot_management",
        Value("managed"),
        "`managed` creates the slot when absent; `require_existing` uses a slot a DBA created and needs `auto_cleanup: false` (a slot the DBA makes again is adopted or refused as `slot_on_orphan` says).",
    ),
    f(
        "pipelines.*.source.postgres.slot_on_orphan",
        Value("halt"),
        "A slot that exists with no state of the pipeline's, or under `require_existing` one made again past the pipeline's position: `halt` refuses to start, naming it; `adopt_resnapshot` takes it over and starts from the current position, snapshotting as `snapshots.mode` says (none under `never`).",
    ),
    f(
        "pipelines.*.source.postgres.source_change_action",
        Value("error"),
        "A start, or a stream reconnect, on a server other than the checkpoint's (another system identifier, or another timeline after a failover): `error` halts `WAL_SOURCE_CHANGED`; `re_snapshot` starts from the new server's position, snapshotting as `snapshots.mode` says (none under `never`). Under either, a promotion the pipeline's failover slot followed (PostgreSQL 17+, the slot synchronized exactly up to the checkpoint, and no Delta table's marker past it) continues the stream, with a warning.",
    ),
    f(
        "pipelines.*.source.postgres.max_wal_lag_bytes",
        Value("null"),
        "Halt the pipeline when its slot holds more WAL than this, to protect the server's disk; at least `64MiB`. `null` only reports `wal_lag_bytes`.",
    ),
    f(
        "pipelines.*.source.mysql.replication_type",
        Value("gtid"),
        "`gtid` follows GTIDs and survives a failover (MySQL `gtid_mode=ON`, MariaDB `gtid_strict_mode=1`); `binlog` follows file and position, which mean something on one server only: on another, the position is lost, as `binlog_purge_action` says. With `binlog`, on MySQL and MariaDB alike, a position in a file the server couldn't have purged (another base name, or after its newest binlog) is another server's; one before its oldest is a purge. The check runs at each start and each time the stream reconnects.",
    ),
    f(
        "pipelines.*.source.mysql.tinyint1_as_bool",
        Value("true"),
        "Read `TINYINT(1)` columns as booleans.",
    ),
    f(
        "pipelines.*.source.mysql.tinyint1_detection",
        Value("information_schema"),
        "Where `TINYINT(1)` is recognised: the catalog (`information_schema`), or `none` to read every `TINYINT` as an integer.",
    ),
    f(
        "pipelines.*.source.mysql.binlog_purge_action",
        Value("error"),
        "When the server can't serve the position the pipeline resumes from (its binlog purged, or under `binlog` another server's): `error` halts; `re_snapshot` starts from the current position, snapshotting as `snapshots.mode` says (none under `never`).",
    ),
    f(
        "pipelines.*.source.mysql.server_id",
        Note("derived from the pipeline's id, in 2147483648…4294967295"),
        "The replica id the binlog stream registers with; each pipeline needs its own, or the server ends one of the streams.",
    ),
    f(
        "pipelines.*.source.mysql.heartbeat",
        Value("60s"),
        "How often an idle server sends a binlog heartbeat; a stream silent for three heartbeats, while the heartbeat's checks fail or find no binlog dump of its connection on the server, is reconnected.",
    ),
    f(
        "pipelines.*.source.kafka.brokers",
        Note("required in the block"),
        "The brokers the source connects to first, each `host:port`.",
    ),
    f(
        "pipelines.*.source.kafka.topic",
        Value("{prefix}.{schema}.{table}"),
        "Which topics are the pipeline's tables: a template of `{prefix}`, `{schema}` and `{table}`, both `{schema}` and `{table}` in it, the rest a topic name's characters. A topic whose name fills it is the table it names (`shop.public.orders` is `public.orders`), selected by `tables.include` and `exclude` as `schema.table`; a topic with `_data_avalanche_` in its name (a Kafka sink's markers) never is. Debezium's MySQL topics name the database where the template says `{schema}`.",
    ),
    f(
        "pipelines.*.source.kafka.prefix",
        Note("required with {prefix} in topic"),
        "`{prefix}` in `topic`: Debezium's `topic.prefix`, or a Kafka sink's `sink.prefix`.",
    ),
    f(
        "pipelines.*.source.kafka.security_protocol",
        Value("sasl_ssl"),
        "How the source reaches the brokers: `plaintext`, `ssl` (TLS), `sasl_plaintext` or `sasl_ssl` (SASL over TLS).",
    ),
    f(
        "pipelines.*.source.kafka.sasl.mechanism",
        Value("scram-sha-512"),
        "The SASL mechanism: `plain`, `scram-sha-256` or `scram-sha-512`.",
    ),
    f(
        "pipelines.*.source.kafka.sasl.user",
        Note("required without credentials_file"),
        "The SASL user.",
    ),
    f(
        "pipelines.*.source.kafka.sasl.password",
        Note("required without credentials_file"),
        "The SASL password. A secret: use `${VAR}`.",
    ),
    f(
        "pipelines.*.source.kafka.sasl.credentials_file",
        Note("required without user and password"),
        "A JSON file holding `user` and `password`; replacing its contents and reloading rotates them.",
    ),
    f(
        "pipelines.*.source.kafka.tls.ca",
        Note("the system's roots"),
        "The CA certificates the brokers' certificates are checked against: a path or inline PEM.",
    ),
    f(
        "pipelines.*.source.kafka.tls.cert",
        Note("required with key; else none"),
        "The client certificate, for brokers that require one: a path or inline PEM.",
    ),
    f(
        "pipelines.*.source.kafka.tls.key",
        Note("required with cert; else none"),
        "The client certificate's private key: a path or inline PEM.",
    ),
    f(
        "pipelines.*.source.kafka.group_id",
        Note("data-avalanche.<id>"),
        "The consumer group the stream commits its offsets to, so that lag tools see its progress. The stream never joins it: the pipeline's lease assigns the partitions, and its own state holds the position it resumes from.",
    ),
    f(
        "pipelines.*.source.kafka.commit_offsets",
        Value("true"),
        "Commit each durable position to `group_id`. `false` commits nothing; the pipeline resumes from its own state either way.",
    ),
    f(
        "pipelines.*.source.kafka.offset_reset_action",
        Value("error"),
        "When the stored offsets can't be resumed (retention deleted the messages, the topic was deleted and created again, or another cluster answers): `error` halts; `re_snapshot` reads each table's topic again from its start, as `snapshots.mode` says for a recovery (none under `never`).",
    ),
    f(
        "pipelines.*.source.kafka.heartbeat",
        Value("60s"),
        "How often the pipeline looks for topics created since its start and partitions added to its topics, and the pace of the stream watchdog. 1 s to 10 m.",
    ),
    f(
        "pipelines.*.source.kafka.envelope",
        Value("debezium"),
        "The shape of the topics' messages: `debezium`, Debezium's change events (`op`, `before`, `after`, `source`): a tombstone is skipped, `op` `t` is a truncate; or `upsert`, an upsert topic's rows (Debezium's `ExtractNewRecordState`, or a Kafka sink's `mirror`): a row is an upsert, and a tombstone, or a row whose `__deleted` is `\"true\"`, is a delete.",
    ),
    f(
        "pipelines.*.source.kafka.encoding",
        Value("json"),
        "The messages' format: `json` (Kafka Connect's `JsonConverter`, each message with its schema: `schemas.enable`), `avro` or `protobuf` (Confluent's converters: the writer's schema id in each message, its schema in `schema_registry`). A JSON message without its schema halts its table: the source doesn't guess types.",
    ),
    f(
        "pipelines.*.source.kafka.schema_registry.url",
        Note("required with source.kafka.encoding avro or protobuf"),
        "The schema registry the writers' schemas are read from: an absolute `http://` or `https://` URL, a path allowed, no user information, query or fragment.",
    ),
    f(
        "pipelines.*.source.kafka.schema_registry.user",
        Note("required with password; else none"),
        "Basic authentication's user, with `password`; or `credentials_file`.",
    ),
    f(
        "pipelines.*.source.kafka.schema_registry.password",
        Note("required with user; else none"),
        "Basic authentication's password. A secret: use `${VAR}`.",
    ),
    f(
        "pipelines.*.source.kafka.schema_registry.credentials_file",
        Note("none"),
        "A JSON file holding `user` and `password`.",
    ),
    f(
        "pipelines.*.source.kafka.schema_registry.tls.ca",
        Note("the system's roots"),
        "The CA certificates the registry's certificate is checked against, for an `https://` URL.",
    ),
    f(
        "pipelines.*.source.kafka.schema_registry.tls.cert",
        Note("required with key; else none"),
        "A client certificate, for an `https://` URL.",
    ),
    f(
        "pipelines.*.source.kafka.schema_registry.tls.key",
        Note("required with cert; else none"),
        "The client certificate's private key.",
    ),
    f(
        "pipelines.*.source.kafka.schema_registry.subject_strategy",
        Value("topic"),
        "How the writers named their subjects (`topic`: `<topic>-key` and `<topic>-value`; `record`; `topic_record`): read for a table whose topic holds no message yet.",
    ),
    f(
        "pipelines.*.source.kafka.properties.*",
        Absent,
        "A librdkafka consumer setting (`client.id`, `fetch.max.bytes`, …). The ones the source sets and their librdkafka aliases, every key with `sasl` or `ssl` in its name, and `plugin.library.paths` are refused.",
    ),
    f(
        "pipelines.*.tables.include",
        Note("required"),
        "The tables to replicate, as globs: `schema.table` on PostgreSQL (`public.*`), bare names on MySQL (`orders`, `payment_*`). `*` stays within one name. Required, non-empty.",
    ),
    f(
        "pipelines.*.tables.exclude",
        Value("[]"),
        "Globs subtracted from `include`, in the same form.",
    ),
    f(
        "pipelines.*.tables.snapshots.mode",
        Value("never"),
        "When a table is copied before its changes stream: `never`, `initial` (once, for a table with no confirmed position), `always` (at every start), or `dump_initial` and `dump_always` (the same, with no streaming after).",
    ),
    f(
        "pipelines.*.tables.snapshots.parallelism",
        Value("1"),
        "How many tables are snapshotted at once. More than 4 warns: each PostgreSQL snapshot holds several connections.",
    ),
    f(
        "pipelines.*.tables.snapshots.chunk_size",
        Value("10000"),
        "Rows per snapshot chunk; a snapshot resumes from its last committed chunk.",
    ),
    f(
        "pipelines.*.tables.snapshots.overrides.*",
        Absent,
        "A snapshot mode for one table, named exactly (no globs).",
    ),
    f(
        "pipelines.*.tables.column_type_overrides.*",
        Absent,
        "A column's target type, keyed `table.column`, in the sink-neutral grammar: `int64`, `decimal(38,10)`, `string`, `timestamp_tz`, `list<int32>`…",
    ),
    f(
        "pipelines.*.tables.numeric_overflow_action",
        Value("string"),
        "A `numeric` wider than 38 digits: `string` writes its text; `error` halts the table.",
    ),
    f(
        "pipelines.*.tables.primary_key.*",
        Absent,
        "The key columns of one table, in place of its primary key (for example a unique index behind `REPLICA IDENTITY USING INDEX`). Changing it means a re-snapshot. A changelog pipeline doesn't need one: a table without a key is logged, not copied.",
    ),
    f(
        "pipelines.*.tables.partitioning.*[].column",
        Note("required in the block"),
        "A partition column of one table (`_ts`, the commit time, is allowed).",
    ),
    f(
        "pipelines.*.tables.partitioning.*[].transform",
        Note("required in the block"),
        "The partition transform; the Delta sink takes `identity` only.",
    ),
    f(
        "pipelines.*.tables.partitioning.*[].n",
        Note("required with transform bucket"),
        "The bucket count of a `bucket` transform.",
    ),
    f(
        "pipelines.*.tables.partitioning.*[].width",
        Note("required with transform truncate"),
        "The width of a `truncate` transform.",
    ),
    f(
        "pipelines.*.sink.type",
        Note("required"),
        "The sink: `delta` (Delta Lake tables), `object_store` (change files) or `kafka` (Debezium events in Kafka topics). Required, with no default. `iceberg` is accepted but refused at start: the Iceberg sink ships in v2.",
    ),
    f(
        "pipelines.*.sink.write_mode",
        Note("mirror; changelog for object_store and kafka"),
        "`mirror`: the tables mirror the source, rows upserted and deleted (on `kafka`, an upsert topic: each row keyed by its primary key, a delete a tombstone). `changelog`: every change appended, in source order, with its before-image; a sink that can't append refuses the pipeline at start. In `changelog` a table without a primary key is tracked too, from the stream on: it isn't copied.",
    ),
    f(
        "pipelines.*.sink.bucket",
        Note("required; not with type kafka"),
        "The bucket (Azure: container) of the pipeline's tables. Not for `kafka`, which writes topics.",
    ),
    f(
        "pipelines.*.sink.prefix",
        Note("the pipeline's id"),
        "The key prefix of the pipeline's tables; each table is `<prefix>/<schema>/<table>/`. For `kafka`, the start of each table's topic, `<prefix>.<schema>.<table>` (Debezium's `topic.prefix`). With `sink.kafka.encoding` `avro` or `protobuf` the prefix also names the schemas (an Avro record's namespace, a Protobuf package), so each of its dot-separated parts is a name: a letter or `_`, then letters, digits and `_`.",
    ),
    f(
        "pipelines.*.sink.flush.seconds",
        Value("30"),
        "Flush when the oldest buffered change is this old. `0` flushes at every transaction; `null` turns the trigger off.",
    ),
    f(
        "pipelines.*.sink.flush.rows",
        Value("100000"),
        "Flush at this many buffered rows; `null` turns the trigger off.",
    ),
    f(
        "pipelines.*.sink.flush.bytes",
        Value("512MiB"),
        "Flush at this much buffered data; `null` turns the trigger off.",
    ),
    f(
        "pipelines.*.sink.max_transaction_batch_rows",
        Value("null"),
        "Commit a source transaction larger than this in slices (its resume point stays at its start). `null` keeps every transaction whole.",
    ),
    f(
        "pipelines.*.sink.max_transaction_buffer_bytes",
        Value("1GiB"),
        "The most one transaction may buffer. Without slicing, reaching it halts the pipeline rather than run the node out of memory.",
    ),
    f(
        "pipelines.*.sink.buffer_capacity_rows",
        Value("200000"),
        "The capacity of the pipeline's internal queues: when the sink can't keep up, reading stops once they fill.",
    ),
    f(
        "pipelines.*.sink.metrics.per_table",
        Value("false"),
        "Add the `table` label to the per-table metrics: snapshot progress and state, the rows written and the MERGE cost (files rewritten, rows copied); it multiplies the series.",
    ),
    f(
        "pipelines.*.sink.iceberg.strategy",
        Value("mor"),
        "v2 (the Iceberg sink): merge-on-read (`mor`) or copy-on-write (`cow`) for new tables.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.type",
        Note("the one block present"),
        "v2: the Iceberg catalog, `glue`, `hive` or `rest`.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.glue.name",
        Note("required in catalog.glue"),
        "v2: the Glue catalog id.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.glue.database",
        Note("source.db"),
        "v2: the Glue database.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.glue.strip_schema",
        Value("false"),
        "v2: name Glue tables `<table>` rather than `<schema>__<table>`.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.hive.url",
        Note("required in catalog.hive"),
        "v2: the Hive Metastore's Thrift address.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.hive.auth",
        Note("none"),
        "v2: the Metastore's SASL mode: `none`, `ldap` or `kerberos`.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.hive.user",
        Note("required with catalog.hive.auth ldap, without credentials_file"),
        "v2: the LDAP user.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.hive.password",
        Note("required with catalog.hive.auth ldap, without credentials_file"),
        "v2: the LDAP password.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.hive.credentials_file",
        Note("required with catalog.hive.auth ldap, without user and password"),
        "v2: a JSON file of the LDAP user and password.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.hive.kerberos.principal",
        Note("required with catalog.hive.auth kerberos"),
        "v2: the Kerberos principal.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.hive.kerberos.keytab",
        Note("required with catalog.hive.auth kerberos"),
        "v2: the Kerberos keytab.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.hive.kerberos.service_name",
        Note("hive"),
        "v2: the Metastore's Kerberos service name.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.hive.tls.enabled",
        Note("false"),
        "v2: TLS to the Metastore.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.hive.tls.ca",
        Absent,
        "v2: the Metastore certificate's CA.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.hive.database",
        Note("source.db"),
        "v2: the Hive database.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.rest.url",
        Note("required in catalog.rest"),
        "v2: the REST catalog's base URL.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.rest.warehouse",
        Absent,
        "v2: the catalog's warehouse.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.rest.prefix",
        Absent,
        "v2: a path before the catalog's `/v1/`.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.rest.auth",
        Value("none"),
        "v2: `none`, `bearer` or `oauth2`; `sigv4` is refused (V-116): the pinned client can't sign requests.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.rest.token",
        Note("required with catalog.rest.auth bearer, without token_file"),
        "v2: the bearer token.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.rest.token_file",
        Note("required with catalog.rest.auth bearer, without token"),
        "v2: a file holding the bearer token.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.rest.oauth2.client_id",
        Note("required with catalog.rest.auth oauth2, without credentials_file"),
        "v2: the OAuth2 client id.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.rest.oauth2.client_secret",
        Note("required with catalog.rest.auth oauth2, without credentials_file"),
        "v2: the OAuth2 client secret.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.rest.oauth2.credentials_file",
        Note("required with catalog.rest.auth oauth2, without client_id and client_secret"),
        "v2: a JSON file of the client id and secret.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.rest.oauth2.token_url",
        Note("required with catalog.rest.auth oauth2"),
        "v2: the IdP's token endpoint.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.rest.oauth2.scope",
        Absent,
        "v2: the scopes asked for.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.rest.sigv4.region",
        Note("required with catalog.rest.auth sigv4"),
        "v2: the SigV4 region.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.rest.sigv4.service",
        Note("required with catalog.rest.auth sigv4"),
        "v2: the SigV4 service.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.rest.tls.ca",
        Absent,
        "v2: the catalog certificate's CA.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.retry.max_attempts",
        Value("5"),
        "v2: catalog retries before the pipeline degrades.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.retry.base_backoff",
        Value("1s"),
        "v2: the first retry's backoff.",
    ),
    f(
        "pipelines.*.sink.iceberg.catalog.retry.max_backoff",
        Value("30s"),
        "v2: the longest backoff.",
    ),
    f(
        "pipelines.*.sink.delta.column_mapping",
        Value("none"),
        "Delta column mapping for new tables; `name` is refused in v1, because delta-rs can't add a column to a column-mapped table.",
    ),
    f(
        "pipelines.*.sink.delta.checkpoint_interval",
        Value("10"),
        "Commits between Delta checkpoints, for new tables (`delta.checkpointInterval`).",
    ),
    f(
        "pipelines.*.sink.delta.log_retention",
        Value("30d"),
        "How long the Delta log keeps its entries, for new tables (`delta.logRetentionDuration`).",
    ),
    f(
        "pipelines.*.sink.delta.timestamp_ntz_as",
        Value("timestamp_ntz"),
        "The Delta type of a `timestamp without time zone` column in a new table: `timestamp_ntz` (reader 3 / writer 7), `timestamp` (as a UTC instant), or `string`.",
    ),
    f(
        "pipelines.*.sink.delta.table_properties.*",
        Absent,
        "A table property for new tables; a `delta.*` key must be on the allow-list.",
    ),
    f(
        "pipelines.*.sink.delta.catalog.type",
        Value("none"),
        "Catalog registration of the Delta tables: `none` (path-based). The others are reserved.",
    ),
    f(
        "pipelines.*.sink.delta.merge_memory_limit",
        Value("null"),
        "The memory ceiling of one table's MERGE; at least `16MiB` when set. A MERGE over it halts the table `SINK_REJECTED`.",
    ),
    f(
        "pipelines.*.sink.object_store.encoding",
        Value("parquet"),
        "The file format of the change files: `parquet`, `jsonl`, `jsona`, `cbor`, `avro` or `csv`.",
    ),
    f(
        "pipelines.*.sink.object_store.compression",
        Value("none"),
        "Compression of a `jsonl`, `jsona`, `cbor` or `csv` file: `none`, `gzip` (`.gz`) or `zstd` (`.zst`). Parquet compresses inside the file (zstd); Avro files are written uncompressed.",
    ),
    f(
        "pipelines.*.sink.kafka.brokers",
        Note("required in the block"),
        "The brokers the sink connects to first, each `host:port`.",
    ),
    f(
        "pipelines.*.sink.kafka.topic",
        Value("{prefix}.{schema}.{table}"),
        "Each table's topic: a template of `{prefix}`, `{schema}` and `{table}`; the rest a topic name's characters, without `_data_avalanche_`. A table's topic doesn't change: a template that now names another topic halts the table. Without both `{schema}` and `{table}` tables share a topic, and each key also carries its table (`__dbz__physicalTableIdentifier`, as Debezium's router writes it). With both, two tables whose names fill it to one topic (`{schema}_{table}`: `sales.order_items` and `sales_order.items`) halt the second. With `encoding` `avro` or `protobuf` such shared-topic tables need `schema_registry.subject_strategy` `record` or `topic_record`.",
    ),
    f(
        "pipelines.*.sink.kafka.markers_topic",
        Note("<prefix>._data_avalanche_markers"),
        "The compacted (`cleanup.policy` `compact`: a policy with `delete` would age markers out, and is refused), one-partition topic of the tables' markers, one record per table. Its name must contain `_data_avalanche_`. No other pipeline on the same Kafka cluster may use it: the config refuses two pipelines whose `brokers` share a broker (in any order), but `brokers` are only bootstrap addresses, so two lists with none in common can still reach one cluster, which the config can't see.",
    ),
    f(
        "pipelines.*.sink.kafka.security_protocol",
        Value("sasl_ssl"),
        "How the sink reaches the brokers: `plaintext`, `ssl` (TLS), `sasl_plaintext` or `sasl_ssl` (SASL over TLS).",
    ),
    f(
        "pipelines.*.sink.kafka.sasl.mechanism",
        Value("scram-sha-512"),
        "The SASL mechanism: `plain`, `scram-sha-256` or `scram-sha-512`.",
    ),
    f(
        "pipelines.*.sink.kafka.sasl.user",
        Note("required without credentials_file"),
        "The SASL user.",
    ),
    f(
        "pipelines.*.sink.kafka.sasl.password",
        Note("required without credentials_file"),
        "The SASL password. A secret: use `${VAR}`.",
    ),
    f(
        "pipelines.*.sink.kafka.sasl.credentials_file",
        Note("required without user and password"),
        "A JSON file holding `user` and `password`; replacing its contents and reloading rotates them.",
    ),
    f(
        "pipelines.*.sink.kafka.tls.ca",
        Note("the system's roots"),
        "The CA certificates the brokers' certificates are checked against: a path or inline PEM.",
    ),
    f(
        "pipelines.*.sink.kafka.tls.cert",
        Note("required with key; else none"),
        "The client certificate, for brokers that require one: a path or inline PEM.",
    ),
    f(
        "pipelines.*.sink.kafka.tls.key",
        Note("required with cert; else none"),
        "The client certificate's private key: a path or inline PEM.",
    ),
    f(
        "pipelines.*.sink.kafka.tombstones",
        Value("true"),
        "After each delete of a table with a key, a tombstone (the key, a null value), as Debezium writes them, so that a compacted topic drops the key. With `write_mode: mirror` the tombstone is the delete, so this can't be `false` (V-161).",
    ),
    f(
        "pipelines.*.sink.kafka.schemas",
        Value("true"),
        "With `encoding: json`, wrap each key and value with its Connect schema, as Kafka Connect's `JsonConverter` does with `schemas.enable`. Avro and Protobuf messages carry their schemas' registry ids instead.",
    ),
    f(
        "pipelines.*.sink.kafka.encoding",
        Value("json"),
        "The messages' format: `json` (Debezium's `JsonConverter`), `avro` (Confluent's `AvroConverter`: the registry's wire format, `0x00` and the schema's id before each datum) or `protobuf` (Confluent's `ProtobufConverter` with `optional.for.nullables`: `0x00`, the schema's id, the message index `0`, then the message; a nullable column is an `optional` field, an array a `repeated` one, and a null array reads as an empty one, and an array holding a null halts the table, as a repeated field has no presence and can't hold a null; fields are numbered by position, so a dropped column or one added before the last can halt the table); `avro` and `protobuf` need `schema_registry`. A table's encoding doesn't change: another one halts the table.",
    ),
    f(
        "pipelines.*.sink.kafka.schema_registry.url",
        Note("required with sink.kafka.encoding avro or protobuf"),
        "The schema registry's REST API, a Confluent Schema Registry or one that speaks its API: `http(s)://host[:port][/path]`. Each table's key and value schemas are registered at the table's first append and whenever they change; a schema the registry refuses (its compatibility check) halts the table (`SINK_REJECTED`, with the registry's reason), and a registry that doesn't answer is retried.",
    ),
    f(
        "pipelines.*.sink.kafka.schema_registry.user",
        Note("required with password; else none"),
        "Basic authentication's user (Confluent Cloud: the API key). With `password`, or use `credentials_file`.",
    ),
    f(
        "pipelines.*.sink.kafka.schema_registry.password",
        Note("required with user; else none"),
        "Basic authentication's password (Confluent Cloud: the API secret). A secret.",
    ),
    f(
        "pipelines.*.sink.kafka.schema_registry.credentials_file",
        Note("none"),
        "A JSON file of `{user, password}`, instead of `user` and `password`.",
    ),
    f(
        "pipelines.*.sink.kafka.schema_registry.tls.ca",
        Note("the system's roots"),
        "The CA certificates that sign the registry's certificate: a path or inline PEM. Only with an `https://` URL.",
    ),
    f(
        "pipelines.*.sink.kafka.schema_registry.tls.cert",
        Note("required with key; else none"),
        "A client certificate, for a registry that asks for one: a path or inline PEM, with `key`.",
    ),
    f(
        "pipelines.*.sink.kafka.schema_registry.tls.key",
        Note("required with cert; else none"),
        "The client certificate's private key: a path or inline PEM.",
    ),
    f(
        "pipelines.*.sink.kafka.schema_registry.subject_strategy",
        Value("topic"),
        "The subjects a table's schemas are registered under, as Confluent's serializers name them: `topic` (`<topic>-key` and `<topic>-value`), `record` (the record's full name, `<prefix>.<schema>.<table>.Key` and `.Envelope`, or `.Value` with `write_mode: mirror`) or `topic_record` (`<topic>-<record name>`). Tables that share a topic need `record` or `topic_record`.",
    ),
    f(
        "pipelines.*.sink.kafka.compression",
        Value("zstd"),
        "The producer's compression: `none`, `gzip`, `snappy`, `lz4` or `zstd`.",
    ),
    f(
        "pipelines.*.sink.kafka.max_message_bytes",
        Value("1MiB"),
        "The largest message the sink produces. A larger one halts its table `SINK_REJECTED`; the topic's `max.message.bytes` must allow it too. 1 KiB – 1,000,000,000 bytes, librdkafka's `message.max.bytes` range.",
    ),
    f(
        "pipelines.*.sink.kafka.transaction_timeout",
        Value("60s"),
        "How long one table's append may take, its transaction open; the broker aborts a transaction older than this. At most the broker's `transaction.max.timeout.ms`. An open transaction stalls `read_committed` readers of its partitions.",
    ),
    f(
        "pipelines.*.sink.kafka.create_topics",
        Value("true"),
        "Create a missing table topic and the markers topic. With `false` a missing table topic halts the table, a missing markers topic every table.",
    ),
    f(
        "pipelines.*.sink.kafka.partitions",
        Note("the broker's num.partitions"),
        "The partition count of the topics the sink creates (the markers topic always has one partition).",
    ),
    f(
        "pipelines.*.sink.kafka.replication_factor",
        Note("the broker's default.replication.factor"),
        "The replication factor of the topics the sink creates (the markers topic included).",
    ),
    f(
        "pipelines.*.sink.kafka.topic_config.*",
        Absent,
        "A setting of the table topics the sink creates (`retention.ms`, `cleanup.policy`, …), not the markers topic's. With `write_mode: mirror` a created topic is compacted (`cleanup.policy=compact`) unless this sets `cleanup.policy`; an existing topic that isn't compacted is used, with a warning.",
    ),
    f(
        "pipelines.*.sink.kafka.properties.*",
        Absent,
        "A librdkafka client setting (`client.id`, `socket.keepalive.enable`, …). The ones the sink sets and their librdkafka aliases, every key with `sasl` or `ssl` in its name, and `plugin.library.paths` are refused.",
    ),
    f(
        "pipelines.*.state.bucket",
        Note("required with sink.type kafka; else sink.bucket"),
        "The bucket of the pipeline's state (positions, snapshot cursors, status). By default it sits under the sink's prefix, in `.pipeline-state/`. Required with a `kafka` sink, which has no bucket.",
    ),
    f(
        "pipelines.*.state.prefix",
        Note("the pipeline's id"),
        "The state's prefix when `state.bucket` is set; `defaults.state.prefix` is its parent.",
    ),
    f(
        "pipelines.*.schema_evolution.enabled",
        Value("true"),
        "Apply the source's safe schema changes to the tables; off, any change halts its table.",
    ),
    f(
        "pipelines.*.schema_evolution.rescan_interval",
        Value("60m"),
        "How often an idle table's schema is read again; `0` turns the rescan off.",
    ),
    f(
        "pipelines.*.lag_target",
        Value("60s"),
        "The replication lag the pipeline should stay under: the console marks the pipeline against it and the node that runs it exports it as `data_avalanche_lag_target_seconds`, for an alert to compare the lag with. `defaults.lag_target` sets it for every pipeline; 1 second to 24 hours (V-140).",
    ),
];

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::str::FromStr;
    use std::time::Duration;

    use serde_json::Value as Json;

    use super::*;
    use crate::units::parse_duration;
    use crate::{ByteSize, FingerprintKey, config_keys, key_mutability, load_str};

    #[test]
    fn every_key_of_the_model_has_one_row_in_its_order() {
        let keys: Vec<String> = config_keys().into_iter().map(|k| k.path).collect();
        let rows: Vec<&str> = FIELD_DOCS.iter().map(|d| d.path).collect();
        assert_eq!(rows, keys);
    }

    #[test]
    fn every_key_has_a_mutability_class() {
        for k in config_keys() {
            assert!(key_mutability(&k.path).is_some(), "{}", k.path);
        }
    }

    /// A PostgreSQL, a MySQL and two Iceberg pipelines (REST and Glue: valid in the file, refused
    /// at start), each with every defaulted key left out; `{auth}` is the API's block, so the JWT
    /// and OAuth2 blocks each resolve once.
    const MINIMAL: &str = r#"
config_version: 1
globals:
  state: { bucket: state }
  api: {auth}
pipelines:
  pg:
    id: pg
    source: { host: h, db: d, user: u, password: p, postgres: { publication: pb, slot: sl } }
    tables: { include: ["public.*"] }
    sink: { type: delta, bucket: lake }
  my:
    id: my
    source: { type: mysql, host: h, db: d, user: u, password: p }
    tables: { include: ["*"] }
    sink: { type: delta, bucket: lake }
  rest:
    id: rest
    source: { host: h, db: d, user: u, password: p, postgres: { publication: pr, slot: sr } }
    tables: { include: ["public.*"] }
    sink: { type: iceberg, bucket: lake, iceberg: { catalog: { rest: { url: "https://c" } } } }
  glue:
    id: glue
    source: { host: h, db: d, user: u, password: p, postgres: { publication: pg2, slot: sg } }
    tables: { include: ["public.*"] }
    sink: { type: iceberg, bucket: lake, iceberg: { catalog: { glue: { name: "1" } } } }
  files:
    id: files
    source: { host: h, db: d, user: u, password: p, postgres: { publication: pf, slot: sf } }
    tables: { include: ["public.*"] }
    sink: { type: object_store, bucket: lake, object_store: {} }
  events:
    id: events
    source: { host: h, db: d, user: u, password: p, postgres: { publication: pk, slot: sk } }
    tables: { include: ["public.*"] }
    sink: { type: kafka, kafka: { brokers: ["k:9092"], sasl: { user: u, password: p } } }
    state: { bucket: state }
  topics:
    id: topics
    source:
      type: kafka
      kafka: { brokers: ["k:9092"], prefix: shop, sasl: { user: u, password: p } }
    tables: { include: ["public.*"] }
    sink: { type: delta, bucket: lake }
  avro_topics:
    id: avro_topics
    source:
      type: kafka
      kafka:
        brokers: ["k:9092"]
        prefix: shop
        sasl: { user: u, password: p }
        encoding: avro
        schema_registry: { url: "https://r" }
    tables: { include: ["public.*"] }
    sink: { type: delta, bucket: lake }
  avro:
    id: avro
    source: { host: h, db: d, user: u, password: p, postgres: { publication: pa, slot: sa } }
    tables: { include: ["public.*"] }
    sink:
      type: kafka
      kafka:
        brokers: ["k:9092"]
        sasl: { user: u, password: p }
        encoding: avro
        schema_registry: { url: "https://r" }
    state: { bucket: state }
"#;

    fn at<'a>(root: &'a Json, path: &str) -> Option<&'a Json> {
        path.split('.').try_fold(root, |v, seg| v.get(seg))
    }

    /// The resolved value at a key's path: the one global value, or the value in each pipeline
    /// that leaves the key out of the file (`written` is the file as JSON).
    fn resolved_values<'a>(resolved: &'a Json, written: &Json, path: &str) -> Vec<&'a Json> {
        match path.strip_prefix("pipelines.*.") {
            Some(rest) => resolved["pipelines"]
                .as_object()
                .unwrap()
                .iter()
                .filter(|(id, _)| at(&written["pipelines"][id.as_str()], rest).is_none())
                .filter_map(|(_, p)| at(p, rest))
                .collect(),
            None => at(resolved, path)
                .filter(|v| !v.is_null())
                .into_iter()
                .collect(),
        }
    }

    /// Whether a default as the reference spells it is the resolved value, compared by the key's
    /// type: `60s` is `1m`, `512MiB` is `536870912`.
    fn same(expects: &str, written: &str, resolved: &Json) -> bool {
        match (expects, resolved) {
            (_, Json::Null) => written == "null",
            ("a duration", Json::String(s)) => {
                parse_duration(written).ok() == parse_duration(s).ok()
            }
            ("a byte size", Json::Number(n)) => {
                ByteSize::from_str(written).ok().map(|b| b.bytes()) == n.as_u64()
            }
            (_, Json::Number(n)) => written.parse::<f64>().ok() == n.as_f64(),
            (_, Json::Bool(b)) => written == b.to_string(),
            (_, Json::String(s)) => written == s,
            (_, Json::Array(_)) => {
                let list: Vec<String> = written
                    .trim_matches(['[', ']'])
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from)
                    .collect();
                serde_json::to_value(list).unwrap() == *resolved
            }
            _ => false,
        }
    }

    #[test]
    fn every_default_stated_as_a_value_is_the_resolved_one() {
        let env: BTreeMap<String, String> = BTreeMap::new();
        // The first document that resolves a key is the one it is checked in: the API's own
        // default auth is the plain one's.
        let resolved: Vec<(Json, Json)> = [
            "{}",
            "{ auth: jwt, jwt: { issuer: i, jwks_url: \"https://k\" } }",
            "{ auth: oauth2, oauth2: { issuer: i, jwks_url: \"https://k\" } }",
        ]
        .iter()
        .map(|auth| {
            let text = MINIMAL.replace("{auth}", auth);
            let loaded = load_str(&text, &env, &FingerprintKey::from_bytes([7; 32])).unwrap();
            let written: Json = serde_saphyr::from_str(&text).unwrap();
            (serde_json::to_value(&loaded.config).unwrap(), written)
        })
        .collect();
        let keys: BTreeMap<String, &'static str> = config_keys()
            .into_iter()
            .map(|k| (k.path, k.expects))
            .collect();
        let mut wrong = Vec::new();
        for doc in FIELD_DOCS {
            let DocDefault::Value(written) = doc.default else {
                continue;
            };
            let path = crate::keys::resolved_path(doc.path);
            let values = resolved
                .iter()
                .map(|(r, written)| resolved_values(r, written, path))
                .find(|v| !v.is_empty())
                .unwrap_or_default();
            if values.is_empty() {
                wrong.push(format!("{}: not in the resolved config", doc.path));
            }
            for v in values {
                if !same(keys[doc.path], written, v) {
                    wrong.push(format!("{}: {written}, resolved {v}", doc.path));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[test]
    fn durations_compare_by_value() {
        assert!(same("a duration", "60s", &Json::String("1m".into())));
        assert!(!same("a duration", "60s", &Json::String("30s".into())));
        assert_eq!(
            parse_duration("30d").unwrap(),
            Duration::from_secs(30 * 86_400)
        );
    }
}
