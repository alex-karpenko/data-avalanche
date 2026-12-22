#!/usr/bin/env bash
# Starts the manual-test setup (README.md): test-infra's k3s, the image built from this tree (or the
# one --image names) and imported, and in the namespace da-manual PostgreSQL, MySQL, MariaDB, RustFS,
# the loader and the chart's data-avalanche pods (3, or --replicas). Safe to run again: it applies
# what changed and rolls the pods onto a rebuilt or another image.
#   test-infra/manual/up.sh                     build the image from the working tree
#   test-infra/manual/up.sh --no-build          use the data-avalanche:k3s image already built
#   test-infra/manual/up.sh --image REPO:TAG    use that image (pulled if Docker hasn't it), no build
#   test-infra/manual/up.sh --replicas N        N data-avalanche pods instead of 3
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
infra="$(dirname "$here")"
repo="$(dirname "$infra")"
ns=da-manual
usage() { echo "usage: $0 [--no-build | --image REPO:TAG] [--replicas N]"; }
fail() { echo "up.sh: $*" >&2; usage >&2; exit 2; }
build=yes image="" image_given=no replicas=3
while [ $# -gt 0 ]; do
  case "$1" in
    --no-build) build=no ;;
    --image) [ $# -ge 2 ] || fail "--image needs an image"; image="$2" image_given=yes; shift ;;
    --image=*) image="${1#*=}" image_given=yes ;;
    --replicas) [ $# -ge 2 ] || fail "--replicas needs a count"; replicas="$2"; shift ;;
    --replicas=*) replicas="${1#*=}" ;;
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
# k3s's name for an image: docker.io/library/postgres:19, docker.io/rustfs/rustfs:1.1.0.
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

step "namespace $ns"
kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
# The console's session key: made once, kept while the namespace lives (a new one signs people out).
if ! kubectl -n "$ns" get secret data-avalanche-console >/dev/null 2>&1; then
  kubectl -n "$ns" create secret generic data-avalanche-console \
    --from-literal=session-key="$(openssl rand -hex 32)" >/dev/null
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

step "data-avalanche ($replicas pods of $da_image)"
helm upgrade --install data-avalanche "$repo/deploy/helm/data-avalanche" -n "$ns" \
  -f "$here/values.yaml" --set-file config="$here/config.yaml" \
  --set "replicaCount=$replicas" \
  --set-string "image.repository=$da_repo" --set-string "image.tag=$da_tag" \
  --set-string "podAnnotations.da-manual/image=$(docker image inspect -f '{{.Id}}' "$da_image")" \
  --wait --timeout 10m >/dev/null
kubectl -n "$ns" get pods

cat <<EOF

The manual-test setup is up. The console:
  KUBECONFIG=$KUBECONFIG kubectl -n $ns port-forward svc/data-avalanche 8080:8080
  then http://localhost:8080/ui/ — user admin, password avalanche
The loader's rates, each minute:
  KUBECONFIG=$KUBECONFIG kubectl -n $ns logs -f deployment/loader
Destroy it: test-infra/manual/down.sh
EOF
