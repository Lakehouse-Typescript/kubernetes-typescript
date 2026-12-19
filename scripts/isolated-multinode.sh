#!/usr/bin/env bash
# Sourced inside the isolated smoke environment.
set -euo pipefail

processes=()
stop_multinode() {
  for ((index=${#processes[@]}-1; index>=0; index--)); do
    kill "${processes[index]}" 2>/dev/null || true
  done
  for pid in "${processes[@]}"; do
    for attempt in {1..100}; do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
    if kill -0 "$pid" 2>/dev/null; then kill -KILL "$pid" 2>/dev/null || true; fi
    wait "$pid" 2>/dev/null || true
  done
}
trap stop_multinode EXIT

ip link add smokefabric type bridge
ip address add 10.200.0.1/24 dev smokefabric
ip link set smokefabric up
if [[ ${KUBERNETES_SMOKE_DUAL_STACK:-false} == true ]]; then
  ip -6 address add fd00:200::1/64 dev smokefabric nodad
  sysctl -w net.ipv6.conf.all.forwarding=1 >/dev/null
  export KUBERNETES_SERVICE_CLUSTER_IP_RANGES="10.96.0.0/12,fd00:96::/112"
fi
export KUBERNETES_API_BIND=10.200.0.1 KUBERNETES_API_PORT=16443 KUBERNETES_API_TOKEN=smoke-token
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=smoke-control-plane \
  -addext subjectAltName=IP:10.200.0.1,IP:10.96.0.1,DNS:kubernetes,DNS:kubernetes.default,DNS:kubernetes.default.svc,DNS:kubernetes.default.svc.cluster.local \
  -keyout "$scratch/api.key" -out "$scratch/api.crt" >/dev/null 2>&1
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 \
  -out "$scratch/service-account.key" >/dev/null 2>&1
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=smoke-client-ca \
  -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign \
  -keyout "$scratch/client-ca.key" -out "$scratch/client-ca.crt" >/dev/null 2>&1
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=smoke-front-proxy-ca \
  -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign \
  -keyout "$scratch/front-proxy-ca.key" -out "$scratch/front-proxy-ca.crt" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -subj /CN=smoke-front-proxy \
  -keyout "$scratch/front-proxy.key" -out "$scratch/front-proxy.csr" >/dev/null 2>&1
printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n' \
  > "$scratch/front-proxy.ext"
openssl x509 -req -in "$scratch/front-proxy.csr" -CA "$scratch/front-proxy-ca.crt" \
  -CAkey "$scratch/front-proxy-ca.key" -set_serial 1 -days 1 -extfile "$scratch/front-proxy.ext" \
  -out "$scratch/front-proxy.crt" >/dev/null 2>&1
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=smoke-node \
  -addext subjectAltName=IP:10.200.0.2,IP:10.200.0.3 \
  -keyout "$scratch/node.key" -out "$scratch/node.crt" >/dev/null 2>&1
export KUBERNETES_TLS_CERT_FILE="$scratch/api.crt" KUBERNETES_TLS_KEY_FILE="$scratch/api.key" NODE_EXTRA_CA_CERTS="$scratch/api.crt"
export KUBERNETES_ROOT_CA_FILE="$scratch/api.crt"
export KUBERNETES_CLIENT_CA_FILE="$scratch/client-ca.crt"
export KUBERNETES_REQUESTHEADER_CLIENT_CA_FILE="$scratch/front-proxy-ca.crt" KUBERNETES_REQUESTHEADER_ALLOWED_NAMES=smoke-front-proxy
export KUBERNETES_AGGREGATION_PROXY_CLIENT_CERT_FILE="$scratch/front-proxy.crt" KUBERNETES_AGGREGATION_PROXY_CLIENT_KEY_FILE="$scratch/front-proxy.key"
export KUBERNETES_CLUSTER_SIGNING_CERT_FILE="$scratch/client-ca.crt" KUBERNETES_CLUSTER_SIGNING_KEY_FILE="$scratch/client-ca.key"
export KUBERNETES_SERVICE_ACCOUNT_SIGNING_KEY_FILE="$scratch/service-account.key"
export KUBERNETES_SERVICE_ACCOUNT_ISSUER=https://kubernetes.default.svc.cluster.local
export KUBERNETES_API_NODE_SCHEME=https KUBERNETES_API_NODE_BEARER_TOKEN=smoke-token
export KUBERNETES_API_NODE_TLS_CA_FILE="$scratch/node.crt" KUBERNETES_API_NODE_PREFERRED_ADDRESS_TYPES=InternalIP
export KUBERNETES_NODE_STATS_TLS_CERT_FILE="$scratch/node.crt" KUBERNETES_NODE_STATS_TLS_KEY_FILE="$scratch/node.key"
export KUBERNETES_NODE_STATS_BEARER_TOKEN=smoke-token
export KUBERNETES_API_SERVER=https://10.200.0.1:16443 KUBERNETES_STORAGE_BACKEND=memory KUBERNETES_LEADER_ELECTION=false
export KUBERNETES_NODE_EVICTION_HARD='{"memory.available":"1Mi","nodefs.available":"1Mi","nodefs.inodesFree":"1","imagefs.available":"1Mi","imagefs.inodesFree":"1"}'
export KUBERNETES_NODE_IMAGE_GC_HIGH_THRESHOLD_PERCENT=100 KUBERNETES_NODE_IMAGE_GC_LOW_THRESHOLD_PERCENT=99
export KUBERNETES_NODE_POD_RESYNC_INTERVAL_MS=5000
if [[ -n ${KUBERNETES_SMOKE_ETCD_BINARY:-} ]]; then
  [[ -x "$KUBERNETES_SMOKE_ETCD_BINARY" ]] || { echo "The etcd binary must be executable." >&2; exit 1; }
  "$KUBERNETES_SMOKE_ETCD_BINARY" --name smoke --data-dir "$scratch/etcd-data" \
    --listen-client-urls http://127.0.0.1:2379 --advertise-client-urls http://127.0.0.1:2379 \
    --listen-peer-urls http://127.0.0.1:2380 --initial-advertise-peer-urls http://127.0.0.1:2380 \
    --initial-cluster smoke=http://127.0.0.1:2380 --log-level error > "$scratch/etcd.log" 2>&1 &
  processes+=("$!")
  ready=false
  for attempt in {1..100}; do
    if node --input-type=module -e 'const r=await fetch("http://127.0.0.1:2379/health"); if(!r.ok) process.exit(1)' >/dev/null 2>&1; then ready=true; break; fi
    sleep 0.2
  done
  if [[ "$ready" != true ]]; then tail -60 "$scratch/etcd.log" >&2; exit 1; fi
  export KUBERNETES_STORAGE_BACKEND=etcd ETCD_ENDPOINTS=http://127.0.0.1:2379
  unset ETCD_AUTH_TOKEN ETCD_CA_FILE ETCD_CERT_FILE ETCD_KEY_FILE
fi
if [[ "${KUBERNETES_SMOKE_NFTABLES:-false}" == true ]]; then
  export KUBERNETES_SERVICE_PROXY_MODE=nftables KUBERNETES_NETWORK_POLICY_MODE=nftables
fi

if [[ ${KUBERNETES_SMOKE_REGISTRY_MIRROR:-false} == true ]]; then
  registry_archives=${KUBERNETES_SMOKE_REGISTRY_ARCHIVES:-${KUBERNETES_SMOKE_IMAGE_ARCHIVES:-}}
  [[ -n $registry_archives ]] || { echo "Image archives are required for the registry mirror." >&2; exit 1; }
  IFS=: read -r -a image_archives <<< "$registry_archives"
  mkdir -p "$scratch/registry-hosts/registry.k8s.io"
  cat > "$scratch/registry-hosts/registry.k8s.io/hosts.toml" <<'EOF'
server = "http://10.200.0.1:5000"
[host."http://10.200.0.1:5000"]
  capabilities = ["pull", "resolve"]
EOF
  python3 "$repo/scripts/smoke_registry.py" --bind 10.200.0.1 --port 5000 "${image_archives[@]}" > "$scratch/registry.log" 2>&1 &
  registry_pid=$!
  processes+=("$registry_pid")
  ready=false
  for attempt in {1..100}; do
    if ! kill -0 "$registry_pid" 2>/dev/null; then break; fi
    if node --input-type=module -e 'const r=await fetch("http://10.200.0.1:5000/v2/"); if(!r.ok) process.exit(1)' >/dev/null 2>&1; then ready=true; break; fi
    sleep 0.1
  done
  if [[ "$ready" != true ]]; then cat "$scratch/registry.log" >&2; exit 1; fi
fi

node_names=(smoke-node-a smoke-node-b)
node_pids=()
for index in 0 1; do
  number=$((index + 1))
  address="10.200.0.$((index + 2))"
  remote="10.200.0.$((2 - index + 1))"
  node_dir="$scratch/node-$index"
  mkdir -p "$node_dir/cni-conf"
  unshare --net sleep infinity &
  pid=$!
  processes+=("$pid")
  node_pids+=("$pid")
  for attempt in {1..50}; do
    [[ "$(readlink "/proc/$pid/ns/net")" != "$(readlink /proc/self/ns/net)" ]] && break
    sleep 0.1
  done
  ip link add "fabric$index" type veth peer name "peer$index"
  ip link set "fabric$index" master smokefabric
  ip link set "fabric$index" up
  ip route add "10.244.$number.0/24" via "$address" dev smokefabric
  ip link set "peer$index" netns "$pid"
  nsenter --target "$pid" --net -- ip link set "peer$index" name eth0
  nsenter --target "$pid" --net -- ip link set lo up
  nsenter --target "$pid" --net -- ip address add "$address/24" dev eth0
  nsenter --target "$pid" --net -- ip link set eth0 up
  nsenter --target "$pid" --net -- sysctl -w net.ipv4.ip_forward=1 >/dev/null
  nsenter --target "$pid" --net -- ip link add smoke0 type bridge
  nsenter --target "$pid" --net -- ip address add "10.244.$number.1/24" dev smoke0
  nsenter --target "$pid" --net -- ip link set smoke0 up
  nsenter --target "$pid" --net -- ip route add "10.244.$((2 - index)).0/24" via "$remote"
  nsenter --target "$pid" --net -- ip route add 10.96.0.0/12 via 10.200.0.1
  nsenter --target "$pid" --net -- iptables -t nat -A POSTROUTING -s "10.244.$number.0/24" \
    -d "10.244.$number.0/24" -m conntrack --ctstate DNAT -j MASQUERADE
  if [[ ${KUBERNETES_SMOKE_DUAL_STACK:-false} == true ]]; then
    ip -6 route add "fd00:244:$number::/64" via "fd00:200::$((index + 2))" dev smokefabric
    nsenter --target "$pid" --net -- ip -6 address add "fd00:200::$((index + 2))/64" dev eth0 nodad
    nsenter --target "$pid" --net -- sysctl -w net.ipv6.conf.all.forwarding=1 >/dev/null
    nsenter --target "$pid" --net -- ip -6 address add "fd00:244:$number::1/64" dev smoke0 nodad
    nsenter --target "$pid" --net -- ip -6 route add "fd00:244:$((2 - index))::/64" via "fd00:200::$((3 - index))"
    nsenter --target "$pid" --net -- ip -6 route add fd00:96::/112 via fd00:200::1
    nsenter --target "$pid" --net -- ip6tables -t nat -A POSTROUTING -s "fd00:244:$number::/64" \
      -d "fd00:244:$number::/64" -m conntrack --ctstate DNAT -j MASQUERADE
  fi
  node --input-type=module - "$node_dir" "$number" "${KUBERNETES_SMOKE_DUAL_STACK:-false}" <<'NODE'
import { existsSync, writeFileSync } from "node:fs";
const [dir, number, dualStack] = process.argv.slice(2);
const subnet = `10.244.${number}.0/24`;
const ipv6Subnet = `fd00:244:${number}::/64`;
const plugins = [{
  type: "bridge", bridge: "smoke0", isGateway: true,
  ipMasq: false, ipam: { type: "host-local", dataDir: dir + "/ipam",
    ...(dualStack === "true" ? { ranges: [[{ subnet }], [{ subnet: ipv6Subnet }]] } : { subnet }),
    routes: [{ dst: "0.0.0.0/0" }, ...(dualStack === "true" ? [{ dst: "::/0" }] : [])] },
}];
if (existsSync(dir + "/../cni/bin/portmap")) plugins.push({ type: "portmap", capabilities: { portMappings: true } });
writeFileSync(dir + "/cni-conf/10-network.conflist", JSON.stringify({
  cniVersion: "1.0.0", name: "isolated", plugins,
}));
NODE
  sed "s|$scratch/cni/conf|$node_dir/cni-conf|g" "$scratch/config.toml" > "$node_dir/config.toml"
  cat >> "$node_dir/config.toml" <<EOF
[[plugins.'io.containerd.transfer.v1.local'.unpack_config]]
  platform = 'linux'
  snapshotter = '$snapshotter'
EOF
  if [[ ${KUBERNETES_SMOKE_REGISTRY_MIRROR:-false} == true ]]; then
    cat >> "$node_dir/config.toml" <<EOF
[plugins.'io.containerd.cri.v1.images'.registry]
  config_path = '$scratch/registry-hosts'
EOF
  fi
  nsenter --target "$pid" --net -- containerd --config "$node_dir/config.toml" \
    --root "$node_dir/root" --state "$node_dir/state" --address "$node_dir/containerd.sock" \
    > "$node_dir/containerd.log" 2>&1 &
  processes+=("$!")
  ready=false
  for attempt in {1..80}; do
    if ctr --address "$node_dir/containerd.sock" version >/dev/null 2>&1; then ready=true; break; fi
    sleep 0.2
  done
  if [[ "$ready" != true ]]; then tail -50 "$node_dir/containerd.log" >&2; exit 1; fi
  ctr --address "$node_dir/containerd.sock" --namespace k8s.io images import --local --snapshotter "$snapshotter" "$scratch/image.tar"
  if [[ -n ${KUBERNETES_SMOKE_IMAGE_ARCHIVES:-} ]]; then
    IFS=: read -r -a image_archives <<< "$KUBERNETES_SMOKE_IMAGE_ARCHIVES"
    for image_archive in "${image_archives[@]}"; do
      ctr --address "$node_dir/containerd.sock" --namespace k8s.io images import --local --snapshotter "$snapshotter" "$image_archive"
    done
  fi
done

node --import tsx src/main.ts > "$scratch/control-plane.log" 2>&1 &
processes+=("$!")
ready=false
for attempt in {1..120}; do
  if node --input-type=module -e 'const r=await fetch(process.env.KUBERNETES_API_SERVER+"/readyz"); if(!r.ok) process.exit(1)' >/dev/null 2>&1; then ready=true; break; fi
  sleep 0.25
done
if [[ "$ready" != true ]]; then tail -60 "$scratch/control-plane.log" >&2; exit 1; fi
for index in 0 1; do
  node_dir="$scratch/node-$index"
  pid="${node_pids[index]}"
  mkdir -p "$node_dir/system-logs"
  export KUBERNETES_NODE_NAME="${node_names[index]}" KUBERNETES_RUNTIME_ENDPOINT="unix://$node_dir/containerd.sock"
  export KUBERNETES_NODE_POD_DATA_DIRECTORY="$node_dir/pods" KUBERNETES_NODE_POD_LOGS_DIRECTORY="$node_dir/logs"
  export KUBERNETES_NODE_SYSTEM_LOGS_DIRECTORY="$node_dir/system-logs"
  export KUBERNETES_NODE_IPS="10.200.0.$((index + 2))" KUBERNETES_NODE_STATS_ADDRESS="10.200.0.$((index + 2))"
  if [[ ${KUBERNETES_SMOKE_DUAL_STACK:-false} == true ]]; then
    export KUBERNETES_NODE_IPS="$KUBERNETES_NODE_IPS,fd00:200::$((index + 2))"
  fi
  nsenter --target "$pid" --net -- node --import tsx src/node/main.ts > "$node_dir/node.log" 2>&1 &
  processes+=("$!")
  nsenter --target "$pid" --net -- node --import tsx src/node/service-proxy-main.ts > "$node_dir/proxy.log" 2>&1 &
  processes+=("$!")
done
if ! KUBERNETES_TEST_MULTINODE_ENDPOINT="$KUBERNETES_API_SERVER" \
  KUBERNETES_TEST_MULTINODE_RUNTIME_A="unix://$scratch/node-0/containerd.sock" \
  KUBERNETES_TEST_MULTINODE_RUNTIME_B="unix://$scratch/node-1/containerd.sock" \
  KUBERNETES_TEST_MULTINODE_POLICY="${KUBERNETES_SMOKE_NETWORK_POLICY:-false}" \
  KUBERNETES_TEST_MULTINODE_DUAL_STACK="${KUBERNETES_SMOKE_DUAL_STACK:-false}" \
  TMPDIR="$scratch" "$repo/node_modules/.bin/tsx" --test tests/isolated-multinode-conformance.test.ts; then
  for log in "$scratch/control-plane.log" "$scratch"/node-*/{node,proxy,containerd}.log; do
    echo "--- $log ---" >&2
    tail -50 "$log" >&2
  done
  exit 1
fi

if [[ -n ${KUBERNETES_SMOKE_E2E_BINARY:-} ]]; then
  if [[ "${KUBERNETES_SMOKE_STATIC_STORAGE:-false}" == true ]]; then
    node scripts/seed-smoke-storage.mjs "$scratch"
  fi
  node --input-type=module - "$scratch" <<'NODE'
import { writeFileSync } from "node:fs";
const dir = process.argv[2];
writeFileSync(dir + "/e2e-kubeconfig.json", JSON.stringify({
  apiVersion: "v1", kind: "Config", "current-context": "smoke",
  clusters: [{ name: "smoke", cluster: { server: process.env.KUBERNETES_API_SERVER, "certificate-authority": dir + "/api.crt" } }],
  users: [{ name: "smoke", user: { token: "smoke-token" } }],
  contexts: [{ name: "smoke", context: { cluster: "smoke", user: "smoke" } }],
}), { mode: 0o600 });
NODE
  report_dir="${KUBERNETES_SMOKE_E2E_REPORT_DIR:-$scratch/e2e-report}"
  mkdir -p "$report_dir"
  mkdir -p "$scratch/e2e-home"
  focus="${KUBERNETES_SMOKE_E2E_FOCUS:-CustomResourceDefinition resources|Watchers should observe|Namespaces should patch}"
  e2e_options=()
  if [[ -n ${KUBERNETES_SMOKE_E2E_REPO_ROOT:-} ]]; then
    e2e_options+=("--repo-root=$KUBERNETES_SMOKE_E2E_REPO_ROOT")
  fi
  e2e_args=(--kubeconfig="$scratch/e2e-kubeconfig.json" --provider=skeleton "${e2e_options[@]}"
    --node-schedulable-timeout=45s --system-pods-startup-timeout=45s --report-dir="$report_dir")
  if [[ -n ${KUBERNETES_SMOKE_GINKGO_BINARY:-} ]]; then
    e2e_command=("$KUBERNETES_SMOKE_GINKGO_BINARY" --procs="${KUBERNETES_SMOKE_E2E_PROCS:-4}"
      --no-color --fail-on-empty --focus="$focus" --timeout="${KUBERNETES_SMOKE_E2E_TIMEOUT:-10m}")
    if [[ ${KUBERNETES_SMOKE_E2E_FAIL_FAST:-true} == true ]]; then e2e_command+=(--fail-fast); fi
    e2e_command+=("$KUBERNETES_SMOKE_E2E_BINARY" -- "${e2e_args[@]}")
  else
    e2e_command=("$KUBERNETES_SMOKE_E2E_BINARY" "${e2e_args[@]}"
      --ginkgo.focus="$focus" --ginkgo.no-color --ginkgo.fail-on-empty
      --ginkgo.fail-fast="${KUBERNETES_SMOKE_E2E_FAIL_FAST:-true}" --ginkgo.timeout="${KUBERNETES_SMOKE_E2E_TIMEOUT:-10m}")
  fi
  if ! HOME="$scratch/e2e-home" "${e2e_command[@]}" > "$scratch/e2e.log" 2>&1; then
    tail -120 "$scratch/e2e.log" >&2
    exit 1
  fi
  tail -35 "$scratch/e2e.log"
fi
