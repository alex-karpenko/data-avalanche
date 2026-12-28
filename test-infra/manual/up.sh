#!/usr/bin/env bash
# Starts the manual-test setup (README.md): test-infra's k3s, the image built from this tree (or the
# one --image names) and imported, and in the namespace da-manual PostgreSQL, MySQL, MariaDB, RustFS,
# the loader, Kafka with its registry, Debezium Connect and the Kafka UI (kafka.yaml), and the
# chart's data-avalanche pods (3, or --replicas), then restarts the Kafka-source pipelines once
# their topics hold messages (kafka.yaml's Job kafka-sources). Safe to run again: it applies what
# changed, reloads a changed config without restarting the pods, and rolls the pods onto a rebuilt
# or another image. The test suites' containers must be stopped first
# (the setup needs Docker's memory): it refuses while they run, or stops them with --stop-tests.
#   test-infra/manual/up.sh                     build the image from the working tree
#   test-infra/manual/up.sh --no-build          use the data-avalanche:k3s image already built
#   test-infra/manual/up.sh --image REPO:TAG    use that image (pulled if Docker hasn't it), no build
#   test-infra/manual/up.sh --replicas N        N data-avalanche pods instead of 3
#   test-infra/manual/up.sh --without-kafka     no Kafka, registry, Connect or UI, no Kafka pipelines
#   test-infra/manual/up.sh --stop-tests        stop the test suites' containers first (docker
#                                               compose stop: their data stays)
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
infra="$(dirname "$here")"
repo="$(dirname "$infra")"
ns=da-manual
usage() { echo "usage: $0 [--no-build | --image REPO:TAG] [--replicas N] [--without-kafka] [--stop-tests]"; }
fail() { echo "up.sh: $*" >&2; usage >&2; exit 2; }
build=yes image="" image_given=no replicas=3 kafka=yes stop_tests=no
while [ $# -gt 0 ]; do
  case "$1" in
    --no-build) build=no ;;
    --image) [ $# -ge 2 ] || fail "--image needs an image"; image="$2" image_given=yes; shift ;;
    --image=*) image="${1#*=}" image_given=yes ;;
    --replicas) [ $# -ge 2 ] || fail "--replicas needs a count"; replicas="$2"; shift ;;
    --replicas=*) replicas="${1#*=}" ;;
    --without-kafka) kafka=no ;;
    --stop-tests) stop_tests=yes ;;
    -h | --help) usage; exit 0 ;;
    *) fail "unknown option $1" ;;
  esac
  shift
done
[[ "$replicas" =~ ^[1-9][0-9]*$ ]] || fail "--replicas takes a count of 1 or more, not '$replicas'"
# The chart names an image by repository and tag (no digest); a reference without a tag is :latest.
case "$image" in
  "") [ "$image_given" = no ] || fail "--image needs an image"; da_image=data-avalanche:k3s ;;
  -*) fail "--image needs an image, not the option '$image'" ;;
  *:) fail "--image takes REPO:TAG, not an empty tag ('$image')" ;;
  *@*) fail "--image takes REPO:TAG, not a digest ('$image')" ;;
  *) da_image="$image"
     [[ "${image##*/}" == *:* ]] || da_image="$image:latest" ;;
esac
da_repo="${da_image%:*}" da_tag="${da_image##*:}"
export KUBECONFIG="$infra/.k3s/kubeconfig.yaml"
k3s() { docker compose -f "$infra/compose.yaml" --profile k3s "$@"; }
step() { printf '\n== %s\n' "$*"; }

# A compose service's image, so these servers move with the release's refresh.
image_of() {
  grep -A3 "^  $1:" "$infra/compose.yaml" | grep -o 'image: *"[^"]*"' | head -1 | sed 's/image: *"//; s/"$//'
}
# k3s's name for an image: docker.io/library/postgres:19, docker.io/rustfs/rustfs:1.0.7.
full_name() {
  case "$1" in
    */*/*) echo "$1" ;;
    */*) case "${1%%/*}" in *.*) echo "$1" ;; *) echo "docker.io/$1" ;; esac ;;
    *) echo "docker.io/library/$1" ;;
  esac
}
# Puts a local image into k3s's containerd (pulled first when Docker doesn't have it).
import() {
  docker image inspect "$1" >/dev/null 2>&1 || docker pull -q "$1" >/dev/null
  docker save "$1" | k3s exec -T k3s ctr images import - >/dev/null
}
import_once() {
  if k3s exec -T k3s ctr images ls -q | grep -qx "$(full_name "$1")"; then return; fi
  echo "importing $1"
  import "$1"
}

# The test suites' containers (test-infra/compose.yaml, k3s apart) take the memory the setup needs.
running=$(docker ps --filter label=com.docker.compose.project=data-avalanche-test \
  --format '{{.Label "com.docker.compose.service"}}' | grep -vx k3s || true)
if [ -n "$running" ]; then
  if [ "$stop_tests" = no ]; then
    echo "up.sh: the test suites' containers are running: $(echo $running)" >&2
    echo "up.sh: stop them first, or run up.sh --stop-tests (test-infra/up.sh starts them again)" >&2
    exit 2
  fi
  step "stopping the test suites' containers"
  # `stop` only: the containers and their volumes stay, nothing is recreated.
  docker compose -f "$infra/compose.yaml" stop $running
fi

step "k3s and the data-avalanche image ($da_image)"
. "$here/k3s-start.sh"
k3s_start
if [ -n "$image" ]; then
  echo "importing $da_image"
  import "$da_image"
elif [ "$build" = yes ]; then
  "$infra/k3s.sh"
else
  "$infra/k3s.sh" --no-build
fi

step "the servers' images"
pg=$(image_of postgres-19); my=$(image_of mysql-97); maria=$(image_of mariadb-123)
rustfs=$(image_of rustfs); awscli=$(image_of rustfs-init)
for i in "$pg" "$my" "$maria" "$rustfs" "$awscli"; do import_once "$i"; done

step "the loader's and the vacuum's images"
docker build -q -t da-manual-loader:dev "$here/loader" >/dev/null
import da-manual-loader:dev
docker build -q -t da-manual-vacuum:dev "$here/vacuum" >/dev/null
import da-manual-vacuum:dev

if [ "$kafka" = yes ]; then
  step "Kafka's, the registry's, Connect's and the UI's images"
  kafka_image=$(image_of kafka); registry=$(image_of schema-registry)
  ui=$(grep -o 'ghcr.io/kafbat/kafka-ui:[^"]*' "$here/kafka.yaml")
  for i in "$kafka_image" "$registry" "$ui"; do import_once "$i"; done
  # Confluent's converters at the registry's own version.
  docker build -q --build-arg "CONFLUENT=${registry##*:}" -t da-manual-connect:dev "$here/connect" >/dev/null
  import da-manual-connect:dev
fi

step "namespace $ns"
kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
# The console's session key: made once, kept while the namespace lives (a new one signs people out).
if ! kubectl -n "$ns" get secret data-avalanche-console >/dev/null 2>&1; then
  kubectl -n "$ns" create secret generic data-avalanche-console \
    --from-literal=session-key="$(openssl rand -hex 32)" >/dev/null
fi

# The broker's throwaway CA and certificate (kafka.yaml), made once, kept while the namespace lives:
# by openssl in the broker's own image, into a temporary directory removed at once.
if [ "$kafka" = yes ] && ! kubectl -n "$ns" get secret kafka-tls >/dev/null 2>&1; then
  tls=$(mktemp -d)
  docker run --rm --user 0 -v "$tls:/out" --entrypoint bash "$kafka_image" -c '
    set -e; cd /out
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 365 \
      -subj "/CN=da-manual Kafka CA" -keyout ca.key -out ca.crt 2>/dev/null
    openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj "/CN=kafka" \
      -keyout server.key -out server.csr 2>/dev/null
    printf "subjectAltName=DNS:kafka,DNS:kafka.da-manual,DNS:kafka.da-manual.svc,DNS:kafka.da-manual.svc.cluster.local\n" > server.ext
    openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 365 \
      -extfile server.ext -out server.crt 2>/dev/null
    chmod 644 ca.crt server.crt server.key'
  kubectl -n "$ns" create secret generic kafka-tls --from-file=ca.crt="$tls/ca.crt" \
    --from-file=server.crt="$tls/server.crt" --from-file=server.key="$tls/server.key" >/dev/null
  rm -rf "$tls"
fi

step "PostgreSQL, MySQL, MariaDB, RustFS, the loader and the vacuum"
# A Job's pod template can't change (a new aws-cli image would be refused): the bucket's Job runs
# again from scratch, harmless, since it creates the bucket only when it's missing.
kubectl -n "$ns" delete job rustfs-bucket --ignore-not-found >/dev/null
sed -e "s|@POSTGRES_IMAGE@|$pg|; s|@MYSQL_IMAGE@|$my|; s|@MARIADB_IMAGE@|$maria|" \
    -e "s|@RUSTFS_IMAGE@|$rustfs|; s|@AWSCLI_IMAGE@|$awscli|" "$here/manifests.yaml" |
  kubectl -n "$ns" apply -f -
kubectl -n "$ns" rollout restart deployment/loader >/dev/null
for s in postgres mysql mariadb rustfs; do kubectl -n "$ns" rollout status "statefulset/$s" --timeout=5m; done
kubectl -n "$ns" wait --for=condition=complete job/rustfs-bucket --timeout=5m
# The loader is ready once every database and table exists: the pipelines start on them.
kubectl -n "$ns" rollout status deployment/loader --timeout=5m

kafka_manifests() {
  sed -e "s|@KAFKA_IMAGE@|$(image_of kafka)|; s|@REGISTRY_IMAGE@|$(image_of schema-registry)|" "$here/kafka.yaml"
}
config="$here/config.yaml"
if [ "$kafka" = yes ]; then
  step "Kafka, the registry, Debezium Connect and its connectors, the Kafka UI"
  # The Jobs run again each time (a Job's pod template can't change): the connectors' PUTs
  # configs, kafka-sources restarts the Kafka-source pipelines once their topics hold messages.
  kubectl -n "$ns" delete job connectors kafka-sources --ignore-not-found >/dev/null
  kafka_manifests | kubectl -n "$ns" apply -f -
  kubectl -n "$ns" rollout restart deployment/connect >/dev/null
  kubectl -n "$ns" rollout status statefulset/kafka --timeout=5m
  for d in schema-registry connect kafka-ui; do kubectl -n "$ns" rollout status "deployment/$d" --timeout=5m; done
  kubectl -n "$ns" wait --for=condition=complete job/connectors --timeout=5m
else
  step "no Kafka (--without-kafka): its servers and pipelines removed"
  kafka_manifests | kubectl -n "$ns" delete --ignore-not-found -f - >/dev/null
  config=$(mktemp)
  trap 'rm -f "$config"' EXIT
  sed '/^  # >>> kafka/,/^  # <<< kafka/d' "$here/config.yaml" > "$config"
fi

step "data-avalanche ($replicas pods of $da_image)"
helm upgrade --install data-avalanche "$repo/deploy/helm/data-avalanche" -n "$ns" \
  -f "$here/values.yaml" --set-file config="$config" \
  --set "replicaCount=$replicas" \
  --set-string "image.repository=$da_repo" --set-string "image.tag=$da_tag" \
  --set-string "podAnnotations.da-manual/image=$(docker image inspect -f '{{.Id}}' "$da_image")" \
  --wait --timeout 10m >/dev/null

# A running cluster takes a changed config by a reload, not by the upgrade: its pods don't restart.
# A pod's own file follows the ConfigMap within a minute or two, so the reload is asked again until
# the cluster runs this config. After a first start there is nothing to do. The call is made
# from the loader's pod, which has Python.
step "the config, reloaded where the cluster runs another"
kubectl -n "$ns" exec -i deployment/loader -- python -c '
import base64, json, sys, time, urllib.error, urllib.request

def post(route, body=b""):
    r = urllib.request.Request(f"http://data-avalanche:8080/v1/config/{route}", data=body, method="POST")
    r.add_header("Authorization", "Basic " + base64.b64encode(b"admin:avalanche").decode())
    if body:
        r.add_header("Content-Type", "application/yaml")
    try:
        with urllib.request.urlopen(r, timeout=30) as a:
            return a.status, a.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except OSError as e:
        return 0, str(e)

config, until = sys.stdin.buffer.read(), time.monotonic() + 240
while True:
    status, text = post("validate", config)
    if status == 422:
        sys.exit(f"the config is refused: {text}")
    if status == 200 and not any(json.loads(text)["changes"].values()):
        print("the cluster runs this config")
        break
    if time.monotonic() > until:
        sys.exit(f"the cluster does not run this config after 4 minutes: {status} {text}")
    if status == 200:
        post("reload")
    time.sleep(5)
' < "$config"

if [ "$kafka" = yes ]; then
  step "the Kafka-source pipelines, restarted once their topics hold messages"
  kubectl -n "$ns" wait --for=condition=complete job/kafka-sources --timeout=10m
fi
kubectl -n "$ns" get pods

cat <<EOF

The manual-test setup is up. The console:
  KUBECONFIG=$KUBECONFIG kubectl -n $ns port-forward svc/data-avalanche 8080:8080
  then http://localhost:8080/ui/ — user admin, password avalanche
The Kafka UI (with Kafka):
  KUBECONFIG=$KUBECONFIG kubectl -n $ns port-forward svc/kafka-ui 8081:8080
  then http://localhost:8081/
The loader's rates, each minute:
  KUBECONFIG=$KUBECONFIG kubectl -n $ns logs -f deployment/loader
Destroy it: test-infra/manual/down.sh
EOF
