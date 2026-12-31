# data-avalanche

Change data capture from PostgreSQL, MySQL, MariaDB and Kafka into Delta Lake tables or change
files on object storage (S3, GCS, Azure Blob), or into Kafka topics, written in Rust. A cluster of nodes
shares the pipelines: membership by gossip, ownership by a lease in the object store, so a node that
leaves or dies hands its pipelines to the others. Each node serves a management API with an embedded
admin console, and each release ships as a container image and a Helm chart, with a documentation
site.

> [!WARNING]
> **Not ready for production.** data-avalanche has not been run against production databases or
> workloads. Until it has been, treat every version as experimental:
>
> - **Breaking changes are possible between versions.** A release's notes say when the config,
>   the state kept in object storage or the management API changed, and the
>   [upgrade runbook](https://alex-karpenko.github.io/data-avalanche/runbooks/upgrade/) gives the
>   steps (some upgrades need every node stopped, or a table copied again).
> - **Tested, but not in production.** The suites run against database containers and storage
>   emulators, a weekly run against real S3, GCS and Azure buckets, and load, chaos and soak runs
>   on a single machine and a small Kubernetes cluster. Production sizes, long outages and real
>   network faults haven't been exercised, and a bug can leave the lake out of step with the
>   source.
> - **It holds resources on your source.** On PostgreSQL it creates a replication slot and a
>   publication; a stopped or stuck pipeline keeps the slot, and the slot keeps WAL on the
>   primary's disk until the pipeline resumes or the slot is dropped.
>
> To try it, point it at a replica or a throwaway copy of the database and at a bucket or prefix
> of its own, and watch the source's disk. Bug reports and feedback are welcome in the issues.

## Sources and targets

- **Sources:** PostgreSQL 15–19 (logical replication, `pgoutput`); MySQL 8.4 and 9.7 LTS and
  MariaDB 10.11–12.3 LTS (the binlog in row format, by GTID or by file and position); Kafka topics
  written by Debezium, or upsert topics, in JSON, Avro or Protobuf (Avro and Protobuf through a
  schema registry).
  The [supported versions](https://alex-karpenko.github.io/data-avalanche/reference/supported-versions/)
  page lists every version the tests run and how often.
- **Sinks:**
  - Delta Lake, one table per source table. It mirrors the table (upserts and deletes by primary
    key), or, in changelog mode, appends every change in the source's order.
  - Change files in the bucket (the object-store sink): the changelog as Parquet, Avro, JSON lines,
    JSON arrays, CBOR or CSV, in a Hive-style layout any reader opens without a table format.
  - Kafka, one topic per table (or a topic tables share): each change as Debezium writes it, in
    JSON, Avro or Protobuf (Avro and Protobuf through a schema registry), each table's changes
    in one Kafka transaction, so a `read_committed` consumer sees each once; or an upsert topic
    of the rows, a delete a tombstone.
  - Apache Iceberg is designed but not built: it waits on the `iceberg-rust` crate.
- **Storage:** Amazon S3 (and S3-compatible stores), Google Cloud Storage, Azure Blob Storage.

## Install and documentation

- **Documentation:** <https://alex-karpenko.github.io/data-avalanche/>, starting with
  [Getting started](https://alex-karpenko.github.io/data-avalanche/getting-started/).
- **Container image:** `ghcr.io/alex-karpenko/data-avalanche:<version>` (`linux/amd64`,
  `linux/arm64`).
- **Helm chart:** `helm install cdc oci://ghcr.io/alex-karpenko/charts/data-avalanche --version <version>`.
- **Releases:** the [GitHub releases](https://github.com/alex-karpenko/data-avalanche/releases)
  carry each version's notes and SBOM.

## Status

The current release is **1.5.2**. data-avalanche is released one minor release at a time, each
planned as milestones in its own folder under `doc/`:
- v1 (1.0.0) in [`doc/v1.0/`](doc/v1.0/README.md), which also holds the conventions every release
  follows;
- 1.1.0 in [`doc/v1.1/`](doc/v1.1/README.md);
- 1.2.0 and the 1.2.1 and 1.2.2 patch releases in [`doc/v1.2/`](doc/v1.2/README.md);
- 1.3.0 in [`doc/v1.3/`](doc/v1.3/README.md);
- 1.4.0 in [`doc/v1.4/`](doc/v1.4/README.md);
- 1.5.0 and the 1.5.1 and 1.5.2 patch releases in [`doc/v1.5/`](doc/v1.5/README.md).

The newest folder's `README.md` says what has landed and what is next. The design of the new
sources and sinks is
[`doc/research/Sources_and_Sinks_Expansion.md`](doc/research/Sources_and_Sinks_Expansion.md).

## Layout

- `crates/`: the application, one crate per subsystem (core types, config, storage and state, the
  PostgreSQL, MySQL and Kafka sources, the pipeline, the serialization codec, the Delta,
  object-store and Kafka sinks, what the Kafka sink and source share, the cluster, the management
  API, telemetry, the test kit, the binary).
- `xtask/`: `cargo xtask docs | deps | audit | bench | chaos | soak`: the generated reference
  pages, the release gates, and the acceptance runs.
- `ui/`: the admin console (Svelte), embedded into the binary.
- `docs/`: the documentation site (Astro Starlight), published to GitHub Pages.
- `deploy/`: the container image (`docker/`), the Helm chart (`helm/`), Grafana dashboards and
  Prometheus alert rules.
- `test-infra/`: the containers the integration and end-to-end tests run against
  (`test-infra/README.md`), and a k3s setup.
- `doc/`: the specifications (`doc/specs/`), the research and design decisions (`doc/research/`),
  the release plans (`doc/v1.0/` to `doc/v1.5/`) and the design gap tracker
  (`doc/analysis/`).
- `prototypes/`: the capability probes the design rests on.
- `.github/workflows/`: CI on pull requests, the weekly and cloud runs, the docs site, the release.

## Building and testing

```sh
(cd ui && npm ci && npm run build)   # the console; without ui/dist the binary has none
cargo build --release -p data-avalanche
cargo test --workspace               # hermetic: no containers needed
test-infra/up.sh                     # then the integration tests, gated by DATA_AVALANCHE_IT=1
```

The test gates are described in [`doc/v1.0/README.md`](doc/v1.0/README.md); the quality gates
(fmt, clippy, the console's and the docs site's npm checks, `cargo xtask docs`) in
[`CLAUDE.md`](CLAUDE.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT), at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in
this project by you, as defined in the Apache-2.0 license, shall be dual licensed as above,
without any additional terms or conditions.
