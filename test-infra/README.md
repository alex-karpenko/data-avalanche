# test-infra

Containers for integration tests. Start with `test-infra/up.sh` (add `matrix` for older engine
versions), stop with `test-infra/down.sh`, and run tests with
`DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test`. GCS tests need the variables from the
GCS section below. The Delta sink's DuckDB cross-read also needs [`uv`](https://docs.astral.sh/uv/)
on `PATH`; it fetches DuckDB itself.

| Service | Image | Host port | Credentials | Profile |
|---|---|---|---|---|
| postgres-19 | postgres:19 | 55419 | avalanche / avalanche, db `avalanche` | default |
| postgres-15…18 | postgres:15…18 | 55415…55418 | same | matrix |
| postgres-tls | postgres:19, TLS required (`postgres-tls.sh`) | 55424 | avalanche / avalanche; `avalanche_cert` by client certificate | default |
| postgres-primary, postgres-replica | postgres:19, a primary and its streaming standby (`postgres-primary.sh`, `postgres-replica.sh`), on tmpfs | 55420, 55421 | avalanche / avalanche | replica |
| postgres-sync-primary, postgres-sync-replica | postgres:19, a primary and a standby that synchronizes its failover slots (`synchronized_standby_slots`, `sync_replication_slots`), on tmpfs | 55422, 55423 | avalanche / avalanche | replica |
| postgres-19-wal-replica | postgres:19, wal_level = replica (DA-SRC-40) | 55425 | same | default |
| mysql-97 | mysql:9.7 (GTID on) | 53397 | root / avalanche, db `avalanche` | default |
| mysql-97-nogtid | mysql:9.7 (GTID off: `replication_type: binlog`; TLS off) | 53398 | same | default |
| mysql-84, mysql-84-nogtid | mysql:8.4, the same two | 53384, 53385 | same | matrix |
| mysql-tls | mysql:9.7 (GTID on), TLS required (`mysql-tls.sh`) | 53386 | root / avalanche; `avalanche_cert` / `unused` with its client certificate | default |
| mariadb-123 | mariadb:12.3 (`gtid_strict_mode=1`) | 53323 | root / avalanche | default |
| mariadb-123-innodb | mariadb:12.3 (InnoDB binlog, 64 KiB files, `gtid_strict_mode=1`); start it: `docker compose -f test-infra/compose.yaml up -d --wait mariadb-123-innodb` | 53324 | root / avalanche | default |
| mariadb-118, mariadb-114, mariadb-1011 | mariadb:11.8, 11.4, 10.11 | 53318, 53314, 53311 | root / avalanche | matrix |
| kafka (the Kafka sink's and source's broker, KRaft; ACLs on, allowing all where none is set) | apache/kafka:4.4.0 | 59092 (PLAINTEXT), 59093 (SASL_PLAINTEXT), 59094 (SSL, client certificate required), 59095 (SASL_SSL) | SASL `avalanche` / `avalanche` (PLAIN, SCRAM-SHA-512) | default |
| schema-registry (the Kafka sink's and source's Avro and Protobuf schemas) | confluentinc/cp-schema-registry:8.4.1 | 58081 (HTTP) | none | default |
| connect (Debezium Connect for the Kafka source's E2E) | built from `manual/connect/Dockerfile`: quay.io/debezium/connect:3.8.0.Final with Confluent's converters 8.4.1 | 58083 (REST) | none | connect |
| rustfs (S3) | rustfs/rustfs:1.0.7 | 59000 | avalanche / avalanche-secret | default |
| azurite (Azure Blob) | mcr.microsoft.com/azure-storage/azurite:3.37.0 | 10000 | Azurite's public dev account | default |
| jaeger (OTLP/HTTP collector, query API) | jaegertracing/jaeger:2.23.0 | 54318 (OTLP), 56686 (query) | — | default |
| k3s (the smoke deploy's Kubernetes) | rancher/k3s:v1.37.4-k3s1, privileged | 56443 (API), 58080 (the chart's API NodePort) | kubeconfig in `test-infra/.k3s/` | k3s |

Bucket / container `data-avalanche-test` is created by the `init` profile (`up.sh` runs it). Azurite keeps
port 10000 because `object_store`'s emulator mode always targets `127.0.0.1:10000`.

Every host port but Azurite's lies inside Linux's ephemeral range (32768–60999), where an outbound
connection (an image pull, a crate download) can take one before its container binds it. CI jobs
run `test-infra/reserve-ports.sh` after checkout: it reserves every port `compose.yaml` publishes
(`net.ipv4.ip_local_reserved_ports`, with `sudo`), so the kernel never gives them out as ephemeral
ports, and names any already taken. On a Linux machine of your own, run it once after a restart.

`kafka` writes its throwaway CA and client pair to `test-infra/.tls/kafka/` at each start (its
server certificate names `localhost`); topics are never auto-created, and a new one has one
partition.

`mysql-tls` writes its throwaway CA and client pair to `test-infra/.tls/mysql/` at each start; its
server certificate names `localhost` only, so a `verify-full` connection to `127.0.0.1` fails by
design.

## PostgreSQL

The PostgreSQL source's tests (`crates/data-avalanche-source-pg/tests/pg`) run against
`postgres-19`; `DATA_AVALANCHE_PG_PORT` points them at another server, and
`.github/workflows/weekly.yml` runs them on PostgreSQL 15–18 every Monday (and on manual dispatch):

```sh
docker compose -f test-infra/compose.yaml --profile matrix up -d --wait postgres-15
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_PG_PORT=55415 cargo test -p data-avalanche-source-pg --test pg --test slot_invalidation -- --skip tls::
```

`postgres-tls` refuses every TCP connection without TLS. At each start it makes a throwaway CA, a
server certificate for `localhost` only (a connection by `127.0.0.1` is a name mismatch, which
the `verify-ca` test needs), and a client certificate for the role
`avalanche_cert`, which authenticates by certificate (`pg_hba` `cert`). It writes the CA and the
client pair to `test-infra/.tls/` (git-ignored) for the TLS tests; the server key stays in the
container. Nothing is committed.

## MySQL and MariaDB

The MySQL source's tests (`crates/data-avalanche-source-mysql/tests`) read the target
`DATA_AVALANCHE_MYSQL`: a server of the table above and the replication mode the tests use on it.
`ci.yml` runs them on every change against `mysql-97` (the default), `mysql-97-nogtid`
(file/position), `mariadb-123` (GTID), `mariadb-123-binlog` (`mariadb-123` in file/position
mode) and `mariadb-123-innodb` (MariaDB 12.3's InnoDB-based binlog, GTID); `.github/workflows/weekly.yml` runs `mysql-84` and `mysql-84-nogtid`, `mariadb-118` and
`mariadb-118-binlog`, and `mariadb-114` and `mariadb-1011` (GTID) every Monday:

```sh
docker compose -f test-infra/compose.yaml --profile matrix up -d --wait mariadb-114
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_MYSQL=mariadb-114 cargo test -p data-avalanche-source-mysql --tests
```

The TLS tests run with the `mysql-97` target only, against `mysql-tls`. Four test binaries
change server-wide state or need the server to themselves, and cargo runs each alone, never
beside the `mysql` tests: `binlog_purge` (`PURGE BINARY LOGS` removes the older binlogs of the
target), `mariadb_compress` (turns `log_bin_compress` on, and back to the server default before
it asserts), `row_metadata` (sets `binlog_row_metadata = MINIMAL`, and back to FULL however the
test ends) and `binlog_rotate` (`FLUSH BINARY LOGS`, then a position no other write moved).
MariaDB keeps a binlog it just closed until its binlog checkpoint moves on, so the purge test
retries for up to 5 s.

## The slice-1 E2E suite

`crates/data-avalanche/tests/e2e` runs the binary as a process against one source and RustFS.
The source is PostgreSQL (`postgres-19`, or `DATA_AVALANCHE_PG_PORT`), or with
`DATA_AVALANCHE_E2E_SOURCE=mysql` the target `DATA_AVALANCHE_MYSQL` names (the table above, default
`mysql-97`). A scenario of one source only skips itself on the other. `ci.yml` runs the suite on
PostgreSQL 19 in its `e2e-postgres` job and on `mysql-97`, `mysql-97-nogtid` and `mariadb-123` in
its `e2e-mysql` job; `weekly.yml` runs it on PostgreSQL 15–18, on `mysql-84`, `mysql-84-nogtid`,
`mariadb-118`, `mariadb-123-binlog`, `mariadb-123-innodb`, `mariadb-114` and `mariadb-1011`:

```sh
docker compose -f test-infra/compose.yaml up -d --wait mysql-97 rustfs
docker compose -f test-infra/compose.yaml --profile init run --rm rustfs-init
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 DATA_AVALANCHE_E2E_SOURCE=mysql DATA_AVALANCHE_MYSQL=mysql-97 \
  cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1
```

The console's flows in a browser (`console_app.rs`, 1.1.0 M15) run the app's Playwright specs
(`ui/e2e/`) against the suite's nodes, when `DATA_AVALANCHE_BROWSER` is set and the binary carries
the app. The first-page budget runs 50 pipelines on PostgreSQL, so the PostgreSQL services allow
64 slots and WAL senders and 300 connections:

```sh
(cd ui && npm ci && npm run build && npx playwright install chromium)
DATA_AVALANCHE_UI=required DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 DATA_AVALANCHE_BROWSER=1 \
  cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1 console_app::
```

On MySQL each test makes a database and a user named `e2e_<test>` (the user's binlog dump shows
the stream is open). Two scenarios change server-wide state: the purge scenarios purge the
target's older binlogs, and the failover scenario (on `mysql-97-nogtid`) makes its database and
user on `mysql-97` too, which must be up. The scenarios that pause a server (`docker pause`) need
the Docker CLI. The faults no server can be asked for (a corrupted compressed transaction, a
failover behind one address) come from a test-only TCP proxy in the suite (`proxy.rs`), which
reads the protocol in the clear: the suite's pipelines use `ssl_mode: disable`.

Each binary the suite starts is a node of its own: its name, API port and gossip port come from
`E2E_*` variables, as a cluster's one config takes them from each pod's environment (a node runs
the cluster's config generation, not its own file). The cluster scenarios (`cluster.rs`) run
three nodes as three processes on loopback, each behind a test-only UDP forwarder
(`forwarder.rs`) that drops a chosen side's gossip (a partition); they also `kill -9`, SIGTERM
and SIGSTOP the nodes. They need no service beyond the source and RustFS.

The reload scenarios (`cluster.rs`'s `a_reload_reaches_every_node`, and `reload.rs`) rewrite that
one config file and call `POST /v1/config/reload` on one node; the others adopt the new config
generation from `globals.state`, and `GET /v1/config/status` reports each node's. Those
scenarios run the API with `auth: none`. The management API scenarios (M9a) need nothing more:
`api.rs` serves the API over TLS with a certificate generated at run time and checks bearer
tokens against a JWKS the test serves on loopback (`idp.rs`); `cluster.rs` drives a pipeline
through a node that doesn't hold it, and leaves and shuts a node down through the API. The
snapshot-job scenarios (M9b, `jobs.rs`) need nothing more either: they ask for jobs through the
API, drop and create a table again to halt it, and `kill -9` the process while a job reads.

## The PostgreSQL failover (replica)

The failover scenario (`crates/data-avalanche/tests/e2e/failover.rs`, M12a) runs a pipeline on
`postgres-primary`, cuts `postgres-replica` off from it, writes on, promotes the replica and moves
the pipeline to it: the start halts with `WAL_SOURCE_CHANGED`, and under
`source_change_action: re_snapshot` it re-snapshots from the promoted server. The replica is made
from the primary's base backup at its first start. The scenario promotes it, so the pair serves
one run: recreate both before the next (the scenario fails with this hint when the replica isn't
in recovery). CI's `e2e-postgres` job starts the pair fresh and sets `DATA_AVALANCHE_PG_REPLICA`, so
it runs the scenario.

The failover-slot scenario (M12d, DA-SRC-33) runs on the second pair: the pipeline's slot is a
failover slot (PostgreSQL 17+), which `postgres-sync-replica` synchronizes through the physical
slot `standby_sync`. The pipeline reads the primary through one address (a proxy in the test).
Once the standby holds the slot, the address is cut off, the standby promoted and the address
moved to it, the pipeline running all along: its reconnect reruns the start, and the stream
continues on the new timeline, without a halt or a re-snapshot. This pair also serves one run;
`DATA_AVALANCHE_PG_SYNC_REPLICA` names it.

```sh
docker compose -f test-infra/compose.yaml --profile replica up -d --wait --force-recreate \
  postgres-primary postgres-replica postgres-sync-primary postgres-sync-replica
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 DATA_AVALANCHE_PG_REPLICA=55420:55421 \
  DATA_AVALANCHE_PG_SYNC_REPLICA=55422:55423 \
  cargo test -p data-avalanche --features e2e-hooks --test e2e -- failover:: --test-threads=1
```

## The smoke deploy (k3s)

The Helm chart's scenarios (`crates/data-avalanche/tests/e2e/k3s.rs`) install the chart with three
pods on a one-node k3s. One (M11a) runs a pipeline from `postgres-19` into RustFS and deletes the
pod that holds it; the other (M21k) runs a pipeline from `postgres-19` to topics on `kafka` and one
from those topics into RustFS, with the image's own Kafka client. `test-infra/k3s.sh` starts the
`k3s` service (profile `k3s`), waits for its node, builds the image from `deploy/docker/Dockerfile`
(about 20 minutes the first time) and imports it; k3s writes its kubeconfig to `test-infra/.k3s/`
(git-ignored). The pods reach `postgres-19`, `rustfs` and `kafka` (its DOCKER listener,
`kafka:19094`) through the chart's `hostAliases`, which the scenario sets from `docker inspect`:
k3s's DNS doesn't forward to Docker's.

```sh
test-infra/up.sh && test-infra/k3s.sh
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 DATA_AVALANCHE_K3S=1 \
  cargo test -p data-avalanche --features e2e-hooks --test e2e -- k3s:: --test-threads=1
```

The kubelet evicts only under 1% free disk (`compose.yaml`): a laptop's Docker disk is often
fuller than the default thresholds (10–15%) allow, which taints the node and schedules nothing.
`test-infra/down.sh` stops k3s and the replica pair with the rest.

## The manual-test setup (k3s)

A whole cluster to try by hand through the web console: the chart's three pods (or
`up.sh --replicas`) on the same k3s, in the namespace `da-manual`, with PostgreSQL, MySQL, MariaDB
and RustFS beside them, nine pipelines and a loader that keeps writing. `test-infra/manual/up.sh`
starts it, `test-infra/manual/down.sh` destroys it; [`manual/README.md`](manual/README.md) has the
rest.

## GCS: a real bucket, not an emulator

`fake-gcs-server` 1.56.1 rejects `object_store`'s path-style PUT (`400 invalid uploadType`) and
doesn't honour preconditions (fake-gcs-server issue #994), so GCS tests use a real bucket.
Re-checked on 2026-09-26 after the bump to `object_store` 0.14.2: fake-gcs 1.56.1 (the current
release; the Docker `latest` tag is the same image) still answers every PUT with
`400 invalid uploadType`, and #994 is still open.

| Variable | Meaning |
|---|---|
| `DATA_AVALANCHE_GCS_BUCKET` | Bucket for integration tests. Tests write only under `data-avalanche-it/<test>/<uuid>/` and delete what they wrote. |
| `GOOGLE_SERVICE_ACCOUNT_PATH` | Path to a service-account key JSON (read by `object_store`). `GOOGLE_SERVICE_ACCOUNT_KEY` (inline JSON) or `GOOGLE_APPLICATION_CREDENTIALS` also work. |
| `DATA_AVALANCHE_SKIP_GCS` | Any non-empty value skips GCS tests. With `DATA_AVALANCHE_IT` set and this unset, a missing bucket or credentials **fails** the test instead of skipping it. |

Bucket requirements:
- The service account needs `roles/storage.objectAdmin` on the bucket, and nothing project-wide.
- **Object versioning off** (conditional writes use generations; see the lease-conformance README).
- A lifecycle rule deleting objects under `data-avalanche-it/` after 1 day, to clean up after crashed runs:
  `gcloud storage buckets update gs://<bucket> --lifecycle-file=lifecycle.json` with
  `{"rule":[{"action":{"type":"Delete"},"condition":{"age":1,"matchesPrefix":["data-avalanche-it/"]}}]}`.

## CI requirements (GitHub Actions)

| Name | Kind | Value |
|---|---|---|
| `GCP_SA_KEY` | repository **secret** | The service-account key JSON, verbatim. The workflow writes it to `$RUNNER_TEMP` and exports `GOOGLE_SERVICE_ACCOUNT_PATH`; it is never echoed. |
| `DATA_AVALANCHE_GCS_BUCKET` | repository **variable** | The CI bucket name (not secret). Prefer a bucket separate from local development. |

`ci.yml` runs on pull requests only: opening a PR and every push to its head branch run it; a push
to a branch with no open PR runs nothing. A merge to `main` runs `cache.yml`, which builds what
`ci.yml`'s jobs build (but not `no-kafka`'s builds) and runs no tests: it saves the Rust build cache
under `main`, the one ref every pull request can restore from, and `ci.yml`'s jobs restore it and
save nothing. Pull requests from forks receive no secrets. The workflow detects the empty secret,
sets `DATA_AVALANCHE_SKIP_GCS=1` and emits a notice, so fork PRs test S3/Azure only; a maintainer
re-runs GCS from a same-repository branch before merging. On a same-repository pull request, a
missing `GCP_SA_KEY` secret or `DATA_AVALANCHE_GCS_BUCKET` variable is a misconfiguration, not a
fork limitation: the workflow prints an `::error::` and fails the integration job. S3 and Azure need
no CI secrets because they run on the emulators above.

## Real S3 and Azure (`cloud.yml`)

Real S3 and Azure Blob run only in `.github/workflows/cloud.yml` (weekly and on manual dispatch) or by
hand, never in `ci.yml`. A test runs when `DATA_AVALANCHE_CLOUD` names its cloud (`s3`, `azure`, or
`s3,azure`); it opens the bucket through `open_bucket`, so credentials come from the standard
chains. Tests write only under `data-avalanche-it/<test>/<uuid>/` and delete what they wrote.

| Name | Kind | Value |
|---|---|---|
| `DATA_AVALANCHE_S3_BUCKET` | repository **variable** | S3 bucket for the tests (versioning off; lifecycle rule on `data-avalanche-it/`, 1 day). |
| `DATA_AVALANCHE_S3_REGION` | repository **variable** | Its region, exported as `AWS_REGION`. |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | repository **secrets** | An IAM user limited to `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` on the bucket and `s3:ListBucket` on it. |
| `DATA_AVALANCHE_AZURE_CONTAINER` | repository **variable** | Blob container for the tests (lifecycle rule on `data-avalanche-it/`, 1 day). |
| `DATA_AVALANCHE_AZURE_ACCOUNT` | repository **variable** | The storage account name, exported as `AZURE_STORAGE_ACCOUNT_NAME`. |
| `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET` | repository **secrets** | A service principal with `Storage Blob Data Contributor` on the container. |

By hand: `DATA_AVALANCHE_CLOUD=s3 DATA_AVALANCHE_S3_BUCKET=<bucket> AWS_REGION=<region> cargo test -p
data-avalanche-state --test lease_conformance real_s3 -- --nocapture` with AWS credentials in the
environment or profile (`azure` / `real_azure` likewise, with `AZURE_*`).

## The E2E suite on another store (M12c)

`DATA_AVALANCHE_E2E_STORE` puts an E2E run's `globals.state` and lake on another store than RustFS:
`azurite` (the binary's Azure path, on the emulator above), or a real cloud, `s3`, `gcs` or `azure`,
through the bucket variable and the credentials of the tables above (`DATA_AVALANCHE_GCS_BUCKET`
and `GOOGLE_SERVICE_ACCOUNT_PATH` for GCS). The binary gets the credentials from the test's
environment. A run writes under `data-avalanche-it/e2e-<test>/<uuid>/` and deletes it at the end.

The cloud subset is the five scenarios `cloud-e2e.txt` names (Q-M12c-4). `ci.yml`'s `e2e-gcs` runs
it on GCS on every PR, on PostgreSQL 19 and MySQL 9.7; `cloud.yml`'s `e2e` runs it on S3, GCS and
Azure weekly and on manual dispatch. One of them reads and writes Kafka, so by hand, with the
source's container and `kafka` up:

```sh
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_E2E_STORE=gcs DATA_AVALANCHE_GCS_BUCKET=<bucket> \
  GOOGLE_SERVICE_ACCOUNT_PATH=<key.json> cargo test -p data-avalanche --features e2e-hooks \
  --test e2e -- --test-threads=1 --exact $(cat test-infra/cloud-e2e.txt)
```

## The acceptance runs (M12c)

`cargo xtask bench`, `cargo xtask chaos` and `cargo xtask soak` run the v1 acceptance runs
(`crates/data-avalanche/tests/load`) against this infrastructure, the binary built in release mode,
and append each measurement to `target/acceptance/results.jsonl`. They run on a developer's machine
(Q-M12-3), with `test-infra/up.sh` done; the E2E source variables pick the source as for the E2E
suite.

| Run | What | Default length |
|---|---|---|
| `bench` | D-V1.3's lag in steady state (p99 at most 60 s) and across a holder's loss (back within 2 minutes), at the product's defaults, each again through Kafka (below); MERGE's cost under random-key churn | about 1 h 30 without the Kafka runs |
| `chaos` | under load: a storage outage shorter and longer than the lease (RustFS through a proxy), a restart of the source's container (`docker compose restart`), a partition of the holder, a Kafka broker outage (below) | about 25 min without the broker's |
| `soak` | three nodes, three pipelines, churn every 10 minutes (a column added, a pause, a leave, a job, a `kill -9`), the lakes checked every hour, `n1`'s memory at most twice its first reading | 24 h |

The knobs, each optional: `DATA_AVALANCHE_LOAD_RATE` (changes a second, 1000; chaos takes a
quarter, the soak a fifth), `DATA_AVALANCHE_LOAD_KEYS` (keys a table, 100 000),
`DATA_AVALANCHE_LOAD_MINUTES` (the steady window, 30), `DATA_AVALANCHE_CHURN_KEYS` (1 000 000),
`DATA_AVALANCHE_CHURN_MINUTES` (10), `DATA_AVALANCHE_SOAK_MINUTES` (1440),
`DATA_AVALANCHE_SOAK_CHURN_MINUTES` (10), `DATA_AVALANCHE_SOAK_CHECK_MINUTES` (60).

The Kafka runs (M21k) put two pipelines on the test broker and schema registry, through Avro: `b`
writes the source's changes to topics, and the test's reads them into Delta.

| Run | What |
|---|---|
| `bench::kafka_lag_at_the_defaults` | the steady-state workload and knobs, both pipelines' lag sampled over the same window: the writer's p99 at most 60 s, the chain's at most the writer's plus 60 s |
| `bench::a_kafka_failover_recovers_within_two_minutes` | the node holding both pipelines is killed; both are back within 2 minutes on another |
| `chaos::a_broker_outage_loses_nothing` | the broker paused (`docker pause`) for 45 s under load: every row lands, both pipelines keep their leases, neither halts |

One alone is its name as the load target's filter, one run at a time with nothing else heavy beside
it (`cargo xtask bench` and `chaos` run them with the others):

```sh
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_LOAD=1 DATA_AVALANCHE_SKIP_GCS=1 \
  cargo test --release --locked -p data-avalanche --features e2e-hooks --test load -- \
  --test-threads=1 --nocapture bench::kafka_lag_at_the_defaults
```

For MySQL 9.7 add `DATA_AVALANCHE_E2E_SOURCE=mysql`. A run shortened by
`DATA_AVALANCHE_LOAD_MINUTES` or `_KEYS` proves the run, not the figures. The outage run leaves the
broker unpaused even when it fails; a run killed outright leaves it paused (`docker unpause
data-avalanche-test-kafka-1`).

## Lease conformance T1–T10 (M2)

`crates/data-avalanche-state/tests/lease_conformance.rs` runs T1–T10 (Clustering §17.4) through
`object_store` and `Leases` on each backend. It replaces `prototypes/lease-conformance` as the
evidence the lease rests on (roadmap R-2).

| Backend | Result | Measured | Command |
|---|---|---|---|
| In memory | PASS | 2026-09-29 | `cargo test -p data-avalanche-state --test lease_conformance in_memory` |
| RustFS 1.0.0 | PASS | 2026-09-29 | `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p data-avalanche-state --test lease_conformance rustfs` |
| Azurite 3.37.0 | PASS | 2026-09-29 | same, `azurite` |
| Real GCS | PASS (bucket `leasetest`, 24 s; owner's run at 3b215ef, before the final-review fixes) | 2026-09-29 | `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_GCS_BUCKET=<bucket> GOOGLE_SERVICE_ACCOUNT_PATH=<key.json> cargo test -p data-avalanche-state --test lease_conformance real_gcs` |
| Real S3 (us-east-1) | PASS (`cloud.yml` run 36604762684, 2.7 s) | 2026-09-29 | `cloud.yml`, job `s3` |
| Real Azure Blob | PASS (`cloud.yml` run 36604762684, 4.4 s) | 2026-09-29 | `cloud.yml`, job `azure` |

In memory, RustFS and Azurite were re-run on the final M2 tree (`feat/claude/impl-v1` after the final-review fix wave). Real S3 and Azure ran on `feat/claude/impl-v1` at 3a287dd, the final M2 tree.

## Storage conditional-write results (M0 Task 12)

| Backend | Create-if-absent | Update-if-version | Measured | Consequence for M2 |
|---|---|---|---|---|
| RustFS 1.0.0 (S3 API) | PASS | PASS | 2026-09-26 | Carries the S3 lease/CAS suite in PR CI |
| Azurite 3.37.0 | PASS | PASS | 2026-09-26 | Carries the Azure lease/CAS suite in PR CI |
| fake-gcs-server 1.56.1 | FAIL (plain PUT → 400 `invalid uploadType`) | not reachable | 2026-09-26 (`object_store` 0.13.2 and 0.14.2) | Dropped |
| Real GCS (`DATA_AVALANCHE_GCS_BUCKET`) | PASS | PASS | 2026-09-26 (bucket `leasetest`) | Carries the GCS lease/CAS suite in PR CI |

RustFS and Azurite rows above were re-measured against this implementation's test code on 2026-09-26
(`test-infra/up.sh`, then `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p
data-avalanche-testkit -- --test-threads=1 --nocapture`): both `rustfs_honours_conditional_writes`
and `azurite_honours_conditional_writes` PASS. The real-GCS row is carried over from the plan
(no GCS credentials available in this environment; `real_gcs_honours_conditional_writes` correctly
prints `skipped: GCS tests need DATA_AVALANCHE_IT=1 and no DATA_AVALANCHE_SKIP_GCS` and reports PASS
as a no-op when `DATA_AVALANCHE_SKIP_GCS=1`) — re-run Step 8 with real credentials to reconfirm before
M2.

Re-run on `object_store` 0.14.2 on 2026-09-26: RustFS and Azurite PASS (same command), and real GCS
PASS (`DATA_AVALANCHE_IT=1 DATA_AVALANCHE_GCS_BUCKET=leasetest GOOGLE_SERVICE_ACCOUNT_PATH=<key.json>
cargo test -p data-avalanche-testkit --test storage_cas real_gcs`), which also reconfirms the real-GCS
row above against this implementation's test code.

## Dependency audit

CI runs `cargo audit` (RustSec) as the last step of the `check` job. It is **non-blocking**: an
advisory fails that step and adds a warning annotation, but the job stays green. To run it locally:

```sh
cargo install cargo-audit --locked   # once; cargo-audit isn't a rustup component, so rust-toolchain.toml can't pin it
cargo audit
```
