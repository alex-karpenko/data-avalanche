# The data-avalanche Helm chart

The data-avalanche nodes as a StatefulSet: a pod's name is its node name (the Downward API's
`POD_NAME`), so a restarted pod keeps its place on the ring (config §6.5.1, D-1). The pods find
each other through a headless Service (`discovery: dns`); their state, the leases and the config
generations are in object storage, so the pods have no volumes.

```sh
helm install cdc oci://ghcr.io/alex-karpenko/charts/data-avalanche --version 1.1.0 \
  --set-file config=config.yaml -f values.yaml
```

## The config

`config` is the data-avalanche config, a map in the values or the file's text (`--set-file`);
`existingConfigMap` names a ConfigMap of your own instead. Every pod has in its environment:

| Variable | Value |
|---|---|
| `POD_NAME`, `POD_NAMESPACE`, `POD_IP` | the Downward API's |
| `DATA_AVALANCHE_DISCOVERY_DNS_NAME` | the headless Service's DNS name |

so the config's cluster block reads:

```yaml
globals:
  cluster:
    discovery: dns
    discovery_dns_name: ${DATA_AVALANCHE_DISCOVERY_DNS_NAME}
    memberlist:
      node_name: ${POD_NAME}
      advertise_addr: ${POD_IP}
```

Secrets reach the config's `${VAR}`s through `env` or `envFrom`; a cloud identity through
`serviceAccount.annotations`. `ci/example-values.yaml` is a complete example, `ci/tls-values.yaml`
one with the API's TLS on; both are in the repository's `deploy/helm/data-avalanche/ci/`.

A changed config reaches a running cluster through the API's reload (`POST /v1/config/reload`),
not through `helm upgrade` alone: a starting node adopts the cluster's latest config generation,
not its file (config §12). The chart has no checksum annotation that would restart the pods.
The kubelet updates a mounted ConfigMap after a delay (up to about a minute), so wait before
`POST /v1/config/reload`, or call `POST /v1/config/validate` first, which reports what a reload
would change.

### The web console

The console is in the config (`globals.console`), so the chart has no switch of its own: with
`enabled: true` every pod serves it under `/ui/` on the API's port, through the chart's Service,
and the install's notes give its address. Its session key (and an OAuth2 client secret) reach the
config through `env` from a Secret; the key must be the same on every pod. Set `public_url` to
the address people's browsers use (required with `auth: oauth2`, where the provider sends them
back to it). `ci/console-values.yaml` is a complete example, with sign-in through an OpenID
provider and the chart's Ingress.

### The Ingress

`ingress.enabled: true` adds an Ingress to the API's Service, at the root of each of
`ingress.hosts` (the console's paths are absolute):

| Path | Type | |
|---|---|---|
| `/` | Exact | Redirected to `/ui/` while the console is on |
| `/ui` | Prefix | The console, its sign-in and its OAuth2 callback |
| `/v1` | Prefix | The API, its live streams included |
| `/metrics` | Exact | Only with `ingress.metrics: true` |

The probes stay inside the cluster. `/metrics` is off by default: it has no authentication, and
each scrape through the Ingress lands on a random pod, so Prometheus would see one series jump
between pods' counters; scrape the pods instead. With the API's TLS on, tell the controller to
reach the pods over HTTPS through `ingress.annotations` (ingress-nginx:
`nginx.ingress.kubernetes.io/backend-protocol: HTTPS`).

### Prometheus and Grafana

With the [Prometheus Operator](https://prometheus-operator.dev/) (kube-prometheus-stack, say),
the chart can add what scrapes the pods and what watches them; each is off by default:

| Value | Adds |
|---|---|
| `monitoring.serviceMonitor.enabled` | A ServiceMonitor of every pod's `/metrics`, under the job `data-avalanche` |
| `monitoring.prometheusRule.enabled` | A PrometheusRule of the alert rules ([`deploy/prometheus/alerts.yaml`](https://github.com/alex-karpenko/data-avalanche/blob/main/deploy/prometheus/alerts.yaml)) |
| `monitoring.dashboards.enabled` | A ConfigMap of the three Grafana dashboards ([`deploy/grafana`](https://github.com/alex-karpenko/data-avalanche/tree/main/deploy/grafana)), labelled for Grafana's dashboard sidecar |

The rules and the dashboards select the job `data-avalanche`: scraped another way, name the
job so. Give each object the labels your Prometheus and Grafana select by
(`monitoring.*.labels`, e.g. `release: kube-prometheus-stack`). With the API's TLS on, the
ServiceMonitor scrapes over HTTPS: give it the CA in `monitoring.serviceMonitor.tlsConfig`.

Grafana's dashboard sidecar searches only its own namespace for the ConfigMap unless told
otherwise (kube-prometheus-stack: `grafana.sidecar.dashboards.searchNamespace: ALL`). The
dashboards' `job` variable selects every release scraped under the job, so with several releases
in one Prometheus the Cluster dashboard shows them together.

```sh
helm install cdc oci://ghcr.io/alex-karpenko/charts/data-avalanche --version 1.1.1 \
  --set-file config=config.yaml -f values.yaml \
  --set monitoring.serviceMonitor.enabled=true,monitoring.prometheusRule.enabled=true \
  --set monitoring.dashboards.enabled=true \
  --set-string monitoring.serviceMonitor.labels.release=kube-prometheus-stack \
  --set-string monitoring.prometheusRule.labels.release=kube-prometheus-stack
```

## Values

| Key | Default | |
|---|---|---|
| `config` | `{}` | The config, a map or text. Required unless `existingConfigMap` |
| `existingConfigMap`, `configKey` | `""`, `config.yaml` | A ConfigMap of your own, and its key |
| `ports.api`, `ports.gossip`, `apiTls` | `8080`, `7946`, `false` | When the config isn't a map that names them (`globals.api.address`, `memberlist.bind_port`, `globals.api.tls.enabled`) |
| `clusterDomain` | `cluster.local` | The cluster's DNS domain, for the discovery name |
| `replicaCount` | `3` | |
| `image.repository`, `image.tag`, `image.pullPolicy` | `ghcr.io/alex-karpenko/data-avalanche`, the chart's `appVersion`, `IfNotPresent` | |
| `env`, `envFrom` | `[]` | The secrets the config names |
| `serviceAccount.create`, `.name`, `.annotations` | `true`, `""`, `{}` | |
| `service.type`, `.nodePort`, `.annotations` | `ClusterIP`, `null`, `{}` | The API, `/metrics` and the probes |
| `ingress.enabled`, `.className`, `.annotations`, `.hosts`, `.tls` | `false`, `""`, `{}`, `[]`, `[]` | `/`, `/ui` and `/v1` at the root of each host (empty: any host); see [The Ingress](#the-ingress) |
| `ingress.metrics` | `false` | Also route `/metrics` |
| `terminationGracePeriodSeconds` | `90` | Above `drain_timeout` (60 s): a deleted pod hands its pipelines off first; raise it with `globals.cluster.drain_timeout` |
| `minReadySeconds` | `30` | Above `rebalance_stabilization` (15 s): a rolling update moves on once the replaced pod's pipelines are back |
| `livenessProbe`, `readinessProbe`, `startupProbe` | `/health/live`, `/health/ready`, `/health/live` | HTTPS when the API's TLS is on |
| `resources` | requests 500m, 1Gi; limit 2Gi | Keep the limit at 2Gi or more: see [Memory](#memory) |
| `podDisruptionBudget.enabled`, `.maxUnavailable` | `true`, `1` | |
| `podSecurityContext`, `securityContext` | non-root (65532), read-only root, no capabilities | `/tmp` is an `emptyDir` |
| `hostAliases` | `[]` | Names the pods resolve beside the cluster's DNS |
| `podAnnotations`, `podLabels`, `nodeSelector`, `tolerations`, `affinity`, `topologySpreadConstraints`, `extraVolumes`, `extraVolumeMounts`, `imagePullSecrets` | empty | |
| `monitoring.serviceMonitor.enabled`, `.labels`, `.interval`, `.tlsConfig` | `false`, `{}`, `30s`, `{}` | See [Prometheus and Grafana](#prometheus-and-grafana) |
| `monitoring.prometheusRule.enabled`, `.labels` | `false`, `{}` | |
| `monitoring.dashboards.enabled`, `.labels`, `.annotations` | `false`, `{grafana_dashboard: "1"}`, `{}` | |

## Memory

A pod's memory follows the size of the tables it writes more than the rate of changes. Each
flush MERGEs every changed table: delta-rs reads the files the changes touch and writes them
again, so changes spread over a whole table (random updates, say) rewrite about all of it, and
the pod's memory rises with the size of those files: a MERGE takes two to three times its table's
size on storage. A pod's pipelines MERGE side by side; `globals.sink.delta.merge_concurrency`,
`auto` by default, lets in only as many as half the pod's limit holds. Size the limit for the
largest tables a pod can own, and for more pipelines than its share: when a pod is lost, the others
take its pipelines.

The image allocates with jemalloc, which hands freed memory back within a second. Up to 1.1.0 it
used the C library's allocator, whose per-thread arenas kept what concurrent MERGEs freed: in a
test of three pipelines of four 200,000-row tables, a process held about 3 GiB with it and 450 to
600 MiB with jemalloc.

Keep the limit at 2Gi, the default, or more. delta-rs sets aside a quarter of the pod's memory
limit for files still uploading, and at least 400 MiB (four of its 100 MiB target files). Under
about 1.6Gi it raises the budget to that floor anyway, on every commit, and warns `target file size
is large for the memory available`, which a node logs once.

Measured on the manual-test setup (`test-infra/manual/`: k3s, three pods, nine pipelines of four
tables each, about 500 changes a second):

| Tables | Limit | Result |
|---|---|---|
| Up to 20,000 rows (2026-12-03) | 2Gi | After an hour: 250–370 MiB a pod, no restarts |
| Up to 200,000 rows (2026-12-03) | 1Gi | Pods with three pipelines passed 1Gi in about 15 minutes and were OOMKilled. Each kill moved its pipelines onto the other pods, which then ran out in turn |
| Growing over the day to 17,000–480,000 rows, `merge_concurrency: auto` (2026-12-09) | 1Gi | After a day: 150–390 MiB resident memory (RSS) a pod after the first hour, the kubelet's working set peaking at 568 MiB, no restarts; MERGEs waited only in the last two hours, at least a minute in all (the counters reset when the pipelines restarted) |
