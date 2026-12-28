# The manual-test setup

A whole data-avalanche cluster to try by hand through the web console: three pods (or `--replicas`)
of the Helm chart on test-infra's k3s, the image built from the working tree (or `--image`), nine
pipelines from PostgreSQL, MySQL and MariaDB into Delta lakes on RustFS, three into change files
beside them and four into Kafka, Debezium reading the same databases into the same Kafka, seven
pipelines reading those topics back into Delta, change files and Kafka, and a loader that never
stops writing. Everything lives in the namespace `da-manual`, apart from the test suites'
containers and the CI smoke deploy.

```sh
test-infra/manual/up.sh              # build the image from the working tree, start everything
test-infra/manual/up.sh --no-build   # use the data-avalanche:k3s image already built
test-infra/manual/up.sh --image ghcr.io/alex-karpenko/data-avalanche:1.1.1
                                     # use that image instead, pulled if Docker hasn't it; no build
test-infra/manual/up.sh --replicas 5 # five data-avalanche pods instead of three (with any of the above)
test-infra/manual/up.sh --without-kafka  # no Kafka, registry, Connect, UI or Kafka pipelines
                                         # (neither the Kafka sinks nor the Kafka sources)
test-infra/manual/up.sh --stop-tests # stop the test suites' containers first (with any of the above)
test-infra/manual/down.sh            # delete everything, stop k3s
test-infra/manual/down.sh --keep-k3s # delete everything, leave k3s running
```

Then reach the console:

```sh
export KUBECONFIG=$PWD/test-infra/.k3s/kubeconfig.yaml
kubectl -n da-manual port-forward svc/data-avalanche 8080:8080
# http://localhost:8080/ui/ — user admin, password avalanche
```

**Stop the test suites' containers first.** The setup takes most of a laptop's Docker memory (k3s
held 4.5 GiB of 7.7 just after a start with Kafka, more as the tables grow), so `up.sh` refuses
while `test-infra/compose.yaml`'s containers run (k3s apart), and names them. `--stop-tests` stops
them (`docker compose stop`: their containers and data stay); `test-infra/up.sh` starts them again
once the setup is down.

Needs Docker, `kubectl` and `helm`. The first `up.sh` builds the image (about 20 minutes) and
imports the servers' images into k3s; a later one with `--no-build` or `--image` takes a few
minutes. `--image` takes `REPO:TAG` (no digest; no tag means `:latest`). `up.sh` is safe to run
again: it applies what changed, reloads a changed `config.yaml` (no pod restarts for it), rolls the
data-avalanche pods onto a rebuilt image, and scales them to `--replicas` (3 when it's left out).
`down.sh` deletes every server's data, the lakes and the cluster's state; the next `up.sh` starts
from nothing.

## What runs

| What | Where | Notes |
|---|---|---|
| data-avalanche | StatefulSet `data-avalanche`, 3 pods (`--replicas`) | The chart with `values.yaml` and `config.yaml`; the console on, `basic` sign-in |
| PostgreSQL | `postgres:5432` | compose.yaml's `postgres-19` image and settings (`wal_level=logical`); user `avalanche` |
| MySQL | `mysql:3306` | compose.yaml's `mysql-97` (row binlog, GTID); root and the pipelines' user `cdc` |
| MariaDB | `mariadb:3306` | compose.yaml's `mariadb-123` (row binlog, `gtid_strict_mode`); root and `cdc` |
| RustFS | `rustfs:9000` | compose.yaml's `rustfs`; the bucket `lake` holds the state (`globals/`), the lakes (`lake/<pipeline>/`) and the change files (`files/<pipeline>/`) |
| The loader | Deployment `loader` | `loader/loader.py` |
| The vacuum | CronJob `vacuum`, every 10 minutes | `vacuum/vacuum.py`: every lake, in delta-rs's Full mode, 15 minutes' retention |
| Kafka | StatefulSet `kafka`, `kafka:9092` (PLAINTEXT), `:9093` (SASL_PLAINTEXT), `:9094` (SASL_SSL) | compose.yaml's `kafka` image, one KRaft node (`kafka.yaml`); SCRAM-SHA-512 user `avalanche`; a throwaway CA (Secret `kafka-tls`); no auto-created topics; logs kept 6 hours or 512 MiB a partition |
| Schema registry | `schema-registry:8081` | compose.yaml's `schema-registry` image; plain HTTP, no authentication |
| Debezium Connect | `connect:8083`, the Job `connectors` | `connect/Dockerfile`: Debezium 3.8 with Confluent's Avro and Protobuf converters |
| The Kafka sources' start | the Job `kafka-sources` | restarts each Kafka-source pipeline once its four topics hold messages (below) |
| The Kafka UI | `kafka-ui:8080` | kafbat's: topics, messages decoded through the registry, consumer groups, connectors |

Every password is `avalanche`, as in the rest of test-infra; the servers' images and settings
come from `compose.yaml`, so they move with each release's refresh. The servers keep their data on
volumes: deleting a server's pod restarts it with its data.

**The databases.** Each server has `shop`, `billing` and `inventory`, with four tables each:

| Database | Tables (changes a second at scale 1) |
|---|---|
| `shop` | `customers` (0.5), `orders` (3), `order_items` (12), `reviews` (40) |
| `billing` | `accounts` (0.5), `invoices` (3), `payments` (12), `ledger` (40) |
| `inventory` | `products` (0.5), `warehouses` (3), `stock` (12), `movements` (40) |

Every table has a `bigint` key `id` and `updated_at`, and columns of the common kinds: strings,
integers, decimals, booleans (`TINYINT(1)` on MySQL and MariaDB), text, JSON and timestamps.

**The pipelines.** One per database: `pg-shop`, `pg-billing`, `pg-inventory`, `my-…` (MySQL) and
`maria-…` (MariaDB), each copying its tables first (`snapshots: { mode: initial }`) and then
streaming, at the product's defaults (a 30 s flush, a 15 s lease).

**The change-file pipelines.** `pg-shop-files`, `my-shop-files` and `maria-shop-files` read each
server's `shop` a second time, into the object-store sink (`sink.type: object_store`, changelog
mode): every change appended to files under `files/<server>-shop/<schema>/<table>/dt=<day>/`, with
a marker beside them. One encoding each: Parquet on PostgreSQL, JSON lines (zstd) on MySQL, Avro
on MariaDB. PostgreSQL's has its own publication and slot (`da_shop_files_pub`, `da_shop_files`).
The files only grow: nothing compacts or deletes them, and the vacuum leaves them alone (it vacuums
Delta tables only).

**The Kafka pipelines.** Four, each a different Kafka sink, into the broker above (a Kafka sink has
no bucket: each keeps its state under `lake/<pipeline>/`):

| Pipeline | Reads | The sink |
|---|---|---|
| `pg-shop-kafka` | PostgreSQL `shop` (its own slot `da_shop_kafka`) | changelog, Debezium JSON with schemas, PLAINTEXT, a topic per table (`pg-shop-kafka.public.orders`, …), zstd |
| `my-billing-kafka` | MySQL `billing` | changelog, Avro, SASL_PLAINTEXT (SCRAM-SHA-512), every table in one topic `my_billing.all` (the record subject strategy), lz4 |
| `maria-inventory-kafka` | MariaDB `inventory` | mirror: upsert topics, compacted, a delete a tombstone; Protobuf, SASL_SSL, 3 partitions |
| `pg-billing-kafka` | PostgreSQL `billing` (its own slot `da_billing_kafka`) | changelog, Avro without tombstones (as Debezium's JDBC sink wants), SASL_SSL, 3 partitions, gzip, its own markers topic, topics kept 6 hours, a 10 s flush |

**Debezium beside them.** Three connectors read what three of the pipelines read, in the same
encoding, into topics prefixed `dbz_`: `dbz-pg-shop` (JSON, its own slot `dbz_shop`),
`dbz-my-billing` (Avro) and `dbz-maria-inventory` (Protobuf, Debezium's `ExtractNewRecordState`,
as an upsert topic). The same row is then in both writers' topics:
`pg-shop-kafka.public.orders` beside `dbz_pg_shop.public.orders`, and so on. Where the two are
meant to differ is the docs' [Debezium compatibility](../../docs/src/content/docs/configuration/kafka.md#debezium-compatibility).

**The Kafka-source pipelines.** Seven read those topics back (`source.type: kafka`, the docs'
[Kafka source](../../docs/src/content/docs/configuration/kafka-source.md)): Debezium's three
connectors' and three of the Kafka sinks', each into another sink, each copying its topics first
(`snapshots: { mode: initial }`: read from their earliest message) and then streaming:

| Pipeline | Reads | Into |
|---|---|---|
| `dbz-pg-shop-delta` | `dbz_pg_shop.public.*`: Debezium's JSON with schemas, PLAINTEXT | a Delta mirror, `lake/dbz-pg-shop/` (beside `lake/pg-shop/`); `offset_reset_action: re_snapshot` |
| `dbz-my-billing-files` | `dbz_my_billing.billing.*`: Debezium's Avro, SASL_PLAINTEXT | change files in JSON arrays, `files/dbz-my-billing/`; its offsets committed to the group `da-manual.dbz-my-billing` |
| `dbz-maria-inventory-delta` | `dbz_maria_inventory.inventory.*`: Debezium's Protobuf upsert topics (`envelope: upsert`), SASL_SSL | a Delta mirror, `lake/dbz-maria-inventory/` |
| `pg-shop-kafka-history` | `pg-shop-kafka.public.*`: our Debezium JSON, PLAINTEXT | a Delta changelog (`write_mode: changelog`), `lake/pg-shop-kafka-history/`: every change a row; no consumer group (`commit_offsets: false`), a 15 s `heartbeat` |
| `pg-billing-kafka-upsert` | `pg_billing.public.*`: our Avro, 3 partitions, the topic-record subjects, SASL_SSL | Kafka again: JSON upsert topics `pg_billing_upsert.public.*`, compacted, PLAINTEXT |
| `dbz-pg-shop-kafka` | `dbz_pg_shop.public.*`: Debezium's JSON with schemas, PLAINTEXT | Kafka again: a Protobuf changelog, `dbz_pg_shop_proto.public.*`, SASL_PLAINTEXT; each event's `source` block names the topic, partition and offset it was read from |
| `maria-inventory-kafka-files` | `maria_inventory.inventory.*`: our Protobuf upsert topics, 3 partitions, SASL_SSL | change files in CSV, `files/maria-inventory-kafka/` |

So each encoding (JSON, Avro, Protobuf), both envelopes (Debezium's change events, upsert rows),
both writers (Debezium, a Kafka sink) and each listener are read, into each kind of sink. A
Debezium MySQL or MariaDB topic names its database where the template says `{schema}`:
`dbz_my_billing.billing.invoices` is the table `billing.invoices`. `my_billing.all` isn't read: a
Kafka source's topics name their tables (V-164). The other five commit their offsets to the
groups `data-avalanche.<pipeline>`, which the Kafka UI shows with their lag.

A Kafka source resolves its tables when it starts, and a topic without a message yet is no table.
At a first `up.sh` its topics are made beside it (Connect's by the connectors' first snapshot, the
Kafka sinks' at their pipelines' start), so the Job `kafka-sources` waits, for each pipeline, until
it runs and each of its four topics holds a message, and restarts it (`POST …/restart`); `up.sh`
waits for the Job. A later `up.sh` restarts them once again, which costs nothing: each resumes
where it was.

```sh
kubectl -n da-manual port-forward svc/kafka-ui 8081:8080         # the Kafka UI: http://localhost:8081/
kubectl -n da-manual exec kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pg-shop-kafka.public.orders \
  --isolation-level read_committed --from-beginning --max-messages 3  # what a consumer must read
```

**The loader** creates the databases, the tables and the `cdc` user, then writes to every table on
its own connection: about half inserts, a third updates and the rest deletes, until a table holds
`LOADER_MAX_ROWS` rows, when it deletes more than it inserts. Each table's rate rises and falls
(±80 %) over `LOADER_WAVE_MINUTES`, each at its own phase, so the console's charts move; at scale
1 the nine databases take about 500 changes a second together. It logs what it did each minute,
and reconnects on its own when a server restarts.

**The lakes grow fast.** Random updates rewrite about a whole table's file each flush, so the
lakes grow with the tables (eleven Delta mirrors with the Kafka sources, and a changelog that only
appends): from 9 GB an hour at the start to 35 GB an hour after ten hours in
M17d's first day run, whose tables outgrew the 20,000-row cap (the loader's deletes then aimed at
random ids, many already gone; they now take the first row from one, so the cap holds); at a
200,000-row cap they filled Docker's disk in three and a half hours and the node evicted every pod. data-avalanche leaves VACUUM to the lake's own
maintenance, so the setup runs it: every 10 minutes the CronJob `vacuum` deletes, with delta-rs's
Full mode, the files a committed version removed 15 minutes ago or more, and any file in a table's
directory that no version names and that is as old. 15 minutes is each table's
`delta.deletedFileRetentionDuration`, which `config.yaml` sets for every table the pipelines create;
a running MERGE's files are younger, so they stay. A read of an older version from outside (DuckDB) can fail on a file it deleted:
run it again. Its commits (VACUUM START and END) can make a pipeline's MERGE retry once ("table
updated during transaction"). Keep the cap of 20,000 rows; raise it only for a short test, and
destroy the setup (`down.sh`) when you're done.

```sh
kubectl -n da-manual logs -f deployment/loader                   # what it wrote, each minute
kubectl -n da-manual set env deployment/loader LOADER_SCALE=3    # three times the rates
kubectl -n da-manual set env deployment/loader LOADER_WAVE_MINUTES=0  # steady rates
kubectl -n da-manual scale deployment/loader --replicas=0        # stop writing
kubectl -n da-manual create job vacuum-now --from=cronjob/vacuum  # vacuum now
kubectl -n da-manual logs job/vacuum-now                          # the tables, the files deleted
```

A vacuum's count is the files it deleted. A run that skips every table fails
(`kubectl -n da-manual get jobs`): the store or its keys, not the MERGEs.

Until 1.1.1 the vacuum ran in Lite mode at no retention, and the log names a removed file for 7
days by default: each run deleted every removed file of the week again, so the runs grew until,
after about a day, they ran back to back (12–16 minutes) and loaded RustFS enough to cost leases
(M17d's day run). With 15 minutes' retention a checkpoint drops a removed file soon after it
expires, and Full mode, which lists a table's files, deletes it whether or not a run saw it in the
log. A table made before `config.yaml` set the retention keeps the 7 days, and the vacuum's log
says so; recreate the setup (`down.sh --keep-k3s`, then `up.sh`).

## Things to try

- **A source restart:** `kubectl -n da-manual delete pod mysql-0` (or `postgres-0`, `mariadb-0`).
- **A node lost:** `kubectl -n da-manual delete pod data-avalanche-1`. Its pipelines move to the
  others, and move back when it returns.
- **A storage outage:** `kubectl -n da-manual scale statefulset rustfs --replicas=0`, then `=1`.
- **A config change:** edit the running config on the console's Config page, or change
  `config.yaml` and run `up.sh --no-build`: it upgrades the chart's release and reloads the config
  once the mounted file has it (about a minute), and no pod restarts. A pod that does restart
  adopts the cluster's latest config generation, not its file.
- **A schema change:** `kubectl -n da-manual exec -it postgres-0 -- psql -U avalanche -d shop`,
  then for example `ALTER TABLE orders ADD COLUMN note text;`.
- **Kafka lost:** `kubectl -n da-manual delete pod kafka-0`. The Kafka pipelines' appends fail and
  are retried; each comes back where its markers say, with nothing written twice to a
  `read_committed` consumer.
- **The registry lost:** `kubectl -n da-manual scale deployment schema-registry --replicas=0`,
  then `=1`. The Avro and Protobuf pipelines' flushes wait, then go on. The Kafka sources reading
  Avro or Protobuf halt nothing: their streams end and reopen from the durable position once the
  registry is back.
- **One table by two roads:** `lake/pg-shop/` (PostgreSQL straight) beside `lake/dbz-pg-shop/`
  (through Debezium and Kafka) hold the same rows a flush or two apart, and
  `lake/pg-shop-kafka-history/` every change of them, in order (DuckDB, below).
- **A schema change through Kafka:** add a column on PostgreSQL's `shop` (above). Debezium's next
  message carries it, and `dbz-pg-shop-delta` adds it to its table (a `schema.applied` event); our
  own `pg-shop-kafka` writes it, and `pg-shop-kafka-history` takes it the same way.
- **Kafka to Kafka:** in the Kafka UI, a message of `dbz_pg_shop_proto.public.orders` beside the one
  its `source` names in `dbz_pg_shop.public.orders`. A snapshot job of a `dbz-pg-shop-kafka` table
  with `"truncate": true` writes a `t` whose `partition` and `offset` are null, then the topic's
  events again, each under the place it had. Give `pg-billing-kafka-upsert`'s sink the brokers and
  the prefix its source reads (`kafka:9094`, `pg_billing`) and the reload is refused (V-169).
- **A key in two partitions:** `kubectl -n da-manual exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh
  --bootstrap-server localhost:9092 --alter --topic dbz_pg_shop.public.customers --partitions 2`.
  The source finds the partition at its next `heartbeat`; once Debezium writes a key it had in
  partition 0 into partition 1, the mirror's table halts `TABLE_NOT_REPLICABLE` (their order is
  unknown). The way out is the docs' [Keys](../../docs/src/content/docs/configuration/kafka-source.md#keys):
  a topic that keeps each key in one partition, or the table in a changelog pipeline; here,
  exclude it (`tables.exclude`, reload).
- **Debezium stopped:** `kubectl -n da-manual scale deployment connect --replicas=0`, then `=1`.
  The `dbz-` pipelines wait at their topics' ends, and go on when Debezium writes again.
- **A schema change on a Kafka table:** add a column on MySQL's `billing` (above): a new version
  of the table's value schema in the registry, in ours (`my_billing.billing.<table>.Envelope`, the
  record strategy) and in Debezium's (`dbz_my_billing.billing.<table>-value`).
- **A truncate on the mirror pipeline:** `TRUNCATE inventory.stock` on MariaDB halts that table
  (an upsert topic can't be emptied); the way out is the docs' (pause, delete the topic and create
  it again compacted, copy the table without truncate).
- **The actions:** pause, resume, restart and flush a pipeline, a node's leave and shutdown, a
  snapshot job's cancel and retry; each lands in Events.

The lakes and the change files can be read from the host with DuckDB after a port-forward to
RustFS (`kubectl -n da-manual port-forward svc/rustfs 9000:9000`); the change files' globs are in
the docs' [object-store sink](../../docs/src/content/docs/configuration/sink.md#the-object-store-sink)
section, for example `read_parquet('s3://lake/files/pg-shop/public/orders/dt=*/*.parquet',
hive_partitioning = true, union_by_name = true)`; the Kafka sources' are
`read_json('s3://lake/files/dbz-my-billing/billing/invoices/dt=*/*.json')` and
`read_csv('s3://lake/files/maria-inventory-kafka/inventory/stock/dt=*/*.csv')`.
