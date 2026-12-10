---
title: Kubernetes
description: "Running a cluster with the Helm chart: the StatefulSet, discovery, secrets, the config, probes and rolling updates."
sidebar:
  order: 2
---

The chart runs the nodes as a **StatefulSet**: a pod's name is its node name, so a restarted pod
keeps its place on the ring. The pods find each other through a headless Service
(`discovery: dns`). They have no volumes: their state is in object storage.

```sh
helm install cdc oci://ghcr.io/alex-karpenko/charts/data-avalanche --version <version> \
  --set-file config=config.yaml -f values.yaml
```

From a checkout, `helm install cdc deploy/helm/data-avalanche …` installs the same chart. The
chart's [README](https://github.com/alex-karpenko/data-avalanche/tree/main/deploy/helm/data-avalanche)
lists every value.

## The config

`config` is the config, as a map in the values or as the file's text (`--set-file`); or
`existingConfigMap` names a ConfigMap of your own. The chart puts in every pod's environment
`POD_NAME`, `POD_NAMESPACE`, `POD_IP` and `DATA_AVALANCHE_DISCOVERY_DNS_NAME`, so the cluster
block reads:

```yaml
config_version: 1
globals:
  cloud: aws
  state:
    bucket: example-cdc-state
  cluster:
    discovery: dns
    discovery_dns_name: ${DATA_AVALANCHE_DISCOVERY_DNS_NAME}
    memberlist:
      node_name: ${POD_NAME}
      advertise_addr: ${POD_IP}
pipelines: {}
```

Secrets reach the config's `${VAR}`s through `env` or `envFrom`, and a cloud identity through
`serviceAccount.annotations` (an EKS role, a GKE or Azure workload identity):

```yaml
env:
  - name: SHOP_DB_PASSWORD
    valueFrom:
      secretKeyRef: { name: shop-db, key: password }
serviceAccount:
  annotations:
    eks.amazonaws.com/role-arn: arn:aws:iam::123456789012:role/data-avalanche
```

:::caution[`helm upgrade` doesn't change the config]
A pod that starts takes the cluster's config generation, not its file, and the chart doesn't
restart pods when the config changes. After `helm upgrade` with a new config, wait for the
kubelet to update the mounted ConfigMap (up to about a minute), check it with
`POST /v1/config/validate`, then apply it with `POST /v1/config/reload`. See
[Config changes](/data-avalanche/runbooks/config-changes/).
:::

## Stopping a pod

A deleted or evicted pod gets `SIGTERM` and hands its pipelines off before it exits. The chart's
`terminationGracePeriodSeconds` is 90 s, above the default `drain_timeout` (60 s). The worst case
of a hand-off is longer (130 s for one pipeline, more for many: the formula is in
[Clusters](/data-avalanche/configuration/cluster/#leases-and-hand-offs)); a pod killed before it
finishes isn't a loss, its pipelines fail over and replay. Raise the grace with `drain_timeout` and
with the number of pipelines per pod.

The chart's PodDisruptionBudget lets one pod go at a time.

## Memory

A pod's memory follows the size of the tables it writes more than the rate of changes: each flush
MERGEs every changed table, and changes spread over a whole table rewrite about all of it, so a
MERGE takes two to three times its table's size on storage. A pod's pipelines MERGE side by side:
`globals.sink.delta.merge_concurrency`, `auto` by default, lets in only as many as half the pod's
limit holds ([A node's MERGEs](/data-avalanche/configuration/sink/#a-nodes-merges)). Size the limit
for the largest tables a pod can own, with room for a lost pod's pipelines.

The image allocates with jemalloc, which hands freed memory back within a second. Up to 1.1.0 it
used the C library's allocator, whose per-thread arenas kept what concurrent MERGEs freed: in a
test of three pipelines of four 200,000-row tables, a process held about 3 GiB with it and 450 to
600 MiB with jemalloc.

Keep the chart's 2Gi limit or more. delta-rs sets aside a quarter of the limit for files still
uploading, at least 400 MiB; under about 1.6Gi it raises the budget to that floor on every commit
and warns `target file size is large for the memory available`, which a node logs once. On a test
cluster with 200,000-row tables, pods at a 1Gi limit were
OOMKilled within about 15 minutes, and each kill moved its pipelines onto pods that then ran out
in turn; with 20,000-row tables and 2Gi they held 250–370 MiB. With jemalloc and
`merge_concurrency: auto`, pods at a 1Gi limit ran a day without a restart, at 150–390 MiB resident
memory (RSS; the kubelet's working set peaked at 568 MiB), while their tables grew to
17,000–480,000 rows (2026-12-09); MERGEs waited only in the last two hours, at least a minute in
all (the counters reset when the pipelines restarted).

## Probes

| Probe | Path | Settings |
|---|---|---|
| startup | `/health/live` | every 5 s, up to 60 failures (5 minutes to start) |
| liveness | `/health/live` | every 10 s, 3 failures |
| readiness | `/health/ready` | every 5 s, 2 failures: ready once the node runs the cluster's config, not ready while it leaves |

A node is ready before its pipelines run: readiness says the node serves the API, not that it has
caught up. Watch the [metrics](/data-avalanche/deployment/observability/) for that.

## Rolling updates

The StatefulSet replaces its pods one at a time, the highest ordinal first, each once the one before
is ready. The pipelines of the pod being replaced move to the others (a planned hand-off), and come
back once the new pod has been a member for `rebalance_stabilization` (15 s). `minReadySeconds`
(30 s by default) paces the rollout, so that a pod's pipelines usually come back before the next pod
rolls. It doesn't wait for them: lower it to roll faster, at the cost of moving some pipelines
twice.

The pods start in parallel (`podManagementPolicy: Parallel`), since a pod's name, not its start
order, places it. Pods that started together and found only some of the others merge within
seconds: each one resolves the Service again every 5 s ([discovery](/data-avalanche/configuration/cluster/#discovery)).

## TLS for the API

With `globals.api.tls.enabled: true` the API and the probes speak HTTPS: set `apiTls: true` when the
config isn't a map the chart can read it from. Pass the certificate and key as `${VAR}`s from a
Secret, or mount them with `extraVolumes` and name their paths.

### The address the other nodes use

Each node gossips the URL of its API, so that any node can show another's detail and pass a node
action on to it (`/v1/nodes/{node}`). Without TLS it is `http://` and the pod's IP. With TLS the
other nodes check the certificate against the name they connect to, so give each pod its DNS name
under the headless Service, which the chart sets as `DATA_AVALANCHE_POD_DNS_NAME`:

```yaml
globals:
  api:
    advertise_url: https://${DATA_AVALANCHE_POD_DNS_NAME}:8443
```

The certificate must cover that name:
`*.<release>-data-avalanche-headless.<namespace>.svc.cluster.local`, the headless Service the chart
names after the release (after the release alone when its name already contains `data-avalanche`;
the part before `-headless` is cut at 52 characters, so a long release name is shortened there:
check it with `kubectl get service`). A node trusts the system's roots and every certificate in its
own `api.tls.cert`: put your CA after the node's certificate there when it is a private one.

## The web console

The [web console](/data-avalanche/deployment/console/) is switched on in the config, so the chart
has no setting for it: with `globals.console.enabled: true` every pod serves it under `/ui/` on the
API's port, through the chart's Service, and the install's notes give its address. Its session key
must be the same on every pod: pass it, and an OAuth2 client secret, from a Secret through `env`:

```yaml
env:
  - name: CONSOLE_SESSION_KEY
    valueFrom:
      secretKeyRef: { name: data-avalanche-console, key: session-key }
config:
  globals:
    console:
      enabled: true
      session_key: ${CONSOLE_SESSION_KEY}
      public_url: https://cdc.example.com    # with auth: oauth2
```

Set `public_url` to the address people's browsers use. `ci/console-values.yaml` in the chart's
directory is a complete example, with sign-in through an OpenID provider and the chart's Ingress.

## Ingress

The chart's Ingress is off by default. On, it routes `/` exactly (redirected to `/ui/` while the
console is on), `/ui` and `/v1` by prefix to the API's Service, at the root of each host: the
console needs the root of its host
([Behind a proxy](/data-avalanche/deployment/console/#behind-a-proxy)).

```yaml
ingress:
  enabled: true
  className: nginx
  hosts: [cdc.example.com]
  tls:
    - secretName: cdc-example-com-tls
      hosts: [cdc.example.com]
```

`ingress.metrics: true` also routes `/metrics`. It is off because `/metrics` has no
authentication, and because each scrape through the Ingress lands on a random pod: Prometheus would
see one series jump between pods' counters. Scrape the pods instead. With the API's TLS on, the
controller must reach the pods over HTTPS: set its annotation in `ingress.annotations` (ingress-nginx:
`nginx.ingress.kubernetes.io/backend-protocol: HTTPS`). The health probes aren't routed.

## Prometheus and Grafana

With the Prometheus Operator, the chart can add a ServiceMonitor of every pod's `/metrics`, a
PrometheusRule of the [alert rules](/data-avalanche/deployment/observability/#alerts) and a
ConfigMap of the [dashboards](/data-avalanche/deployment/observability/#dashboards) for Grafana's
sidecar. Each is off by default; give each the labels your Prometheus and Grafana select by:

```yaml
monitoring:
  serviceMonitor:
    enabled: true
    labels: { release: kube-prometheus-stack }
  prometheusRule:
    enabled: true
    labels: { release: kube-prometheus-stack }
  dashboards:
    enabled: true
```

Grafana's dashboard sidecar searches only its own namespace for the ConfigMap unless told
otherwise (kube-prometheus-stack: `grafana.sidecar.dashboards.searchNamespace: ALL`). The
dashboards' `job` variable selects every release scraped under the job: with several releases in
one Prometheus the Cluster dashboard shows them together.

With the API's TLS on, the ServiceMonitor scrapes over HTTPS: give it the CA in
`monitoring.serviceMonitor.tlsConfig`.
