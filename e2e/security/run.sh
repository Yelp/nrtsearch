#!/bin/bash
# Security end-to-end test on the current kubectl cluster: cert-manager issues the certificates,
# two nodes run with client TLS, replication mTLS and auth, and the CLI checks what is allowed.
# The setup follows docs/security.rst.
#
# Run from the repo root: e2e/security/run.sh
#   SKIP_BUILD=1    reuse the nrtsearch-e2e:local image
#   KIND_CLUSTER=x  load the image into this kind cluster
#   KEEP=1          keep the namespace afterwards
set -uo pipefail
NS=nrt-e2e
HERE=$(cd "$(dirname "$0")" && pwd)
OUT=$HERE/out
CERT_MANAGER_VERSION=v1.16.5
mkdir -p "$OUT"
pass=0
fail=0

check() {
  if [ "$2" = "$3" ]; then echo "PASS  $1"; pass=$((pass + 1)); else echo "FAIL  $1 (got $2, want $3)"; fail=$((fail + 1)); fi
}

diagnostics() {
  kubectl -n $NS get all,certificates,issuers,secrets -o wide > "$OUT/resources.txt" 2>&1
  kubectl -n $NS describe pods > "$OUT/pods.txt" 2>&1
  for pod in node-0 node-1; do kubectl -n $NS logs $pod > "$OUT/$pod.log" 2>&1; done
}

die() { echo "SETUP FAILED: $1"; diagnostics; exit 1; }

# --- image ---
if [ -z "${SKIP_BUILD:-}" ]; then
  ./gradlew -q :installDist || die "installDist"
  docker build -q -t nrtsearch-e2e:local -f "$HERE/Dockerfile" . > /dev/null || die "docker build"
fi
if [ -n "${KIND_CLUSTER:-}" ]; then
  kind load docker-image nrtsearch-e2e:local --name "$KIND_CLUSTER" > /dev/null || die "kind load"
fi

# --- cert-manager and certificates ---
helm repo add jetstack https://charts.jetstack.io --force-update > /dev/null
helm upgrade --install cert-manager jetstack/cert-manager -n cert-manager --create-namespace \
  --version $CERT_MANAGER_VERSION --set crds.enabled=true --wait --timeout 5m > /dev/null || die "cert-manager install"
kubectl delete namespace $NS --ignore-not-found --wait > /dev/null
kubectl create namespace $NS > /dev/null
# The webhook can refuse requests for a short while after its pod is ready.
for i in $(seq 1 30); do kubectl -n $NS apply -f "$HERE/manifests/certs.yaml" > /dev/null 2>&1 && break; sleep 2; done
kubectl -n $NS apply -f "$HERE/manifests/certs.yaml" > /dev/null || die "apply certs"
kubectl -n $NS wait certificate --all --for=condition=Ready --timeout=120s > /dev/null || die "certificates not ready"

# --- callers: random keys, stored only as SHA-256 ---
key() { openssl rand -hex 32; }
sha() { printf %s "$1" | openssl dgst -sha256 | awk '{print $NF}'; }
ADMIN=$(key); READER=$(key); WRITER=$(key)
cat > "$OUT/callers.yaml" <<EOF
callers:
  - name: admin
    apiKeySha256: "$(sha $ADMIN)"
    grants: [{indices: ["*"], permissions: [ADMIN]}]
  - name: reader
    apiKeySha256: "$(sha $READER)"
    grants: [{indices: [testIdx], permissions: [SEARCH]}]
  - name: writer
    apiKeySha256: "$(sha $WRITER)"
    grants: [{indices: [testIdx], permissions: [WRITE]}]
  - name: admin-client
    certSubject: "CN=admin-client"
    grants: [{indices: ["*"], permissions: [ADMIN]}]
EOF
kubectl -n $NS create secret generic nrt-callers --from-file=callers.yaml="$OUT/callers.yaml" > /dev/null
rm "$OUT/callers.yaml"

# --- nodes and client ---
kubectl -n $NS apply -f "$HERE/manifests/nrtsearch.yaml" > /dev/null || die "apply nrtsearch"
kubectl -n $NS rollout status statefulset/node --timeout=300s > /dev/null || die "nodes not running"
kubectl -n $NS rollout status deployment/client --timeout=300s > /dev/null || die "client not running"

exe() { kubectl -n $NS exec deploy/client -- "$@"; }
put() { kubectl -n $NS exec -i deploy/client -- sh -c "cat > $1"; }
TLS="--tlsCaFile /client/ca.crt"
CERT="--tlsCertFile /client/tls.crt --tlsKeyFile /client/tls.key"
# OK, or why a CLI call failed: its gRPC status or TLS error.
result() {
  local out
  out=$(exe "$@" 2>&1) && { echo OK; return; }
  for r in UNAUTHENTICATED PERMISSION_DENIED "No subject alternative names" CERTIFICATE_REQUIRED UNAVAILABLE; do
    grep -q "$r" <<< "$out" && { echo "$r"; return; }
  done
  echo "other failure"
}
# A CLI call to a node's client port, with an API key ("" for none).
cli() { node=$1; apikey=$2; shift 2; result env NRTSEARCH_API_KEY="$apikey" nrtsearch_client --host $node.node -p 8000 $TLS "$@"; }
hits() { exe env NRTSEARCH_API_KEY="$ADMIN" nrtsearch_client --host $1.node -p 8000 $TLS search -f /tmp/all.json 2>/dev/null | grep -A1 totalHits | grep -oE '[0-9]+' | head -1; }

for i in $(seq 1 60); do [ "$(cli node-0 "" status)" = OK ] && [ "$(cli node-1 "" status)" = OK ] && break; sleep 2; done

echo '{"indexName":"testIdx","field":[{"name":"doc_id","type":"_ID","search":true,"storeDocValues":true},{"name":"vendor_name","type":"TEXT","search":true,"store":true}]}' | put /tmp/fields.json
echo '{"indexName":"testIdx","mode":1}' | put /tmp/primary.json
echo '{"indexName":"testIdx","mode":2,"primaryAddress":"node-0.node","port":8001}' | put /tmp/replica.json
echo '{"indexName":"testIdx","topHits":10,"retrieveFields":["doc_id"]}' | put /tmp/all.json
printf 'doc_id,vendor_name\n0,first vendor\n1,second vendor\n' | put /tmp/docs1.csv
printf 'doc_id,vendor_name\n2,third vendor\n3,fourth vendor\n' | put /tmp/docs2.csv
printf 'doc_id,vendor_name\n9,ninth vendor\n' | put /tmp/docs3.csv
for node in node-0 node-1; do
  cli $node "$ADMIN" createIndex -i testIdx > /dev/null
  cli $node "$ADMIN" registerFields -f /tmp/fields.json > /dev/null
done

# --- replication over mTLS, both directions ---
check "primary starts its index"                     "$(cli node-0 "$ADMIN" startIndex -f /tmp/primary.json)" OK
check "replica starts its index via mTLS to primary" "$(cli node-1 "$ADMIN" startIndex -f /tmp/replica.json)" OK
cli node-0 "$WRITER" addDocuments -i testIdx -f /tmp/docs1.csv -t csv > /dev/null
cli node-0 "$WRITER" refresh -i testIdx > /dev/null
for i in $(seq 1 30); do [ "$(hits node-1)" = 2 ] && break; sleep 1; done
check "replica serves the primary's documents"       "$(hits node-1)" 2
cli node-0 "$WRITER" addDocuments -i testIdx -f /tmp/docs2.csv -t csv > /dev/null
cli node-0 "$WRITER" refresh -i testIdx > /dev/null
for i in $(seq 1 30); do [ "$(hits node-1)" = 4 ] && break; sleep 1; done
check "new documents reach the replica (push)"       "$(hits node-1)" 4

# --- authentication ---
check "status without credentials (open method)"     "$(cli node-1 "" status)" OK
check "no credentials rejected"                      "$(cli node-1 "" indices)" UNAUTHENTICATED
check "wrong API key rejected"                       "$(cli node-1 wrong-key indices)" UNAUTHENTICATED
check "client certificate alone accepted"            "$(cli node-1 "" $CERT indices)" OK
check "wrong key with a valid certificate rejected"  "$(cli node-1 wrong-key $CERT indices)" UNAUTHENTICATED
check "plaintext client rejected"                    "$(result env NRTSEARCH_API_KEY="$ADMIN" nrtsearch_client --host node-1.node -p 8000 indices)" UNAVAILABLE

# --- authorization ---
check "reader can search its index"                  "$(cli node-1 "$READER" search -f /tmp/all.json)" OK
check "reader cannot write"                          "$(cli node-0 "$READER" addDocuments -i testIdx -f /tmp/docs3.csv -t csv)" PERMISSION_DENIED
check "reader cannot list indices (needs ADMIN on *)" "$(cli node-1 "$READER" indices)" PERMISSION_DENIED
check "writer can index"                             "$(cli node-0 "$WRITER" addDocuments -i testIdx -f /tmp/docs3.csv -t csv)" OK
check "writer cannot create an index"                "$(cli node-0 "$WRITER" createIndex -i otherIdx)" PERMISSION_DENIED

# --- server hostname verification by clients ---
IP=$(kubectl -n $NS get pod node-1 -o jsonpath='{.status.podIP}')
check "connecting by IP fails the hostname check"    "$(result env NRTSEARCH_API_KEY="$ADMIN" nrtsearch_client --host $IP -p 8000 $TLS indices)" "No subject alternative names"
check "--tlsAuthority names the certificate"         "$(result env NRTSEARCH_API_KEY="$ADMIN" nrtsearch_client --host $IP -p 8000 $TLS --tlsAuthority node-1.node indices)" OK

# --- replication port from the CLI ---
check "replication CLI over mTLS"                    "$(result nrtsearch_client $TLS $CERT currSearcherVer --replicationTls -i testIdx --host node-1.node -p 8001)" OK
check "replication CLI without a certificate fails"  "$(result nrtsearch_client $TLS currSearcherVer --replicationTls -i testIdx --host node-1.node -p 8001)" CERTIFICATE_REQUIRED

diagnostics
[ -z "${KEEP:-}" ] && kubectl delete namespace $NS --wait=false > /dev/null
echo "RESULT: $pass passed, $fail failed"
[ $fail = 0 ]
