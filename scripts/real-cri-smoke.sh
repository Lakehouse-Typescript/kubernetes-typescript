#!/usr/bin/env bash
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
privileged=${KUBERNETES_SMOKE_PRIVILEGED:-false}
if [[ "$privileged" != true && "$privileged" != false ]]; then
  echo "KUBERNETES_SMOKE_PRIVILEGED must be true or false." >&2
  exit 1
fi
snapshotter=native
if [[ "$privileged" == true ]]; then snapshotter=overlayfs; fi
snapshotter=${KUBERNETES_SMOKE_SNAPSHOTTER:-$snapshotter}
if [[ "$snapshotter" != native && "$snapshotter" != overlayfs ]]; then
  echo "KUBERNETES_SMOKE_SNAPSHOTTER must be native or overlayfs." >&2
  exit 1
fi

if [[ ${KUBERNETES_SMOKE_CLUSTER:-false} == true ]]; then
  export KUBERNETES_SMOKE_SERVICE_PROXY=true
fi

if [[ ${1:-} != --scope ]]; then
  if [[ "$privileged" == true && $(id -u) != 0 ]]; then
    echo "The privileged smoke check requires root in a dedicated Linux environment." >&2
    exit 1
  fi
  if [[ "$privileged" != true && $(id -u) == 0 ]]; then
    echo "Run this smoke check as a regular Linux user with a systemd user session." >&2
    exit 1
  fi
  for tool in systemd-run unshare nsenter cat containerd ctr runc node gcc tar busybox ip mount realpath; do
    command -v "$tool" >/dev/null || { echo "Missing required command $tool" >&2; exit 1; }
  done
  if [[ ${KUBERNETES_SMOKE_SERVICE_PROXY:-false} == true ]]; then
    [[ -n ${KUBERNETES_SMOKE_CNI_BIN_DIR:-} ]] || { echo "CNI binaries are required for Service routing." >&2; exit 1; }
    for tool in iptables iptables-save iptables-restore ip6tables ip6tables-save ip6tables-restore; do
      command -v "$tool" >/dev/null || { echo "Missing required command $tool" >&2; exit 1; }
    done
  fi
  if [[ ${KUBERNETES_SMOKE_NETWORK_POLICY:-false} == true && ${KUBERNETES_SMOKE_SERVICE_PROXY:-false} != true ]]; then
    echo "Service routing is required for the NetworkPolicy smoke check." >&2
    exit 1
  fi
  if [[ ${KUBERNETES_SMOKE_CLUSTER_DNS:-false} == true && ${KUBERNETES_SMOKE_SERVICE_PROXY:-false} != true ]]; then
    echo "Service routing is required for the cluster DNS smoke check." >&2
    exit 1
  fi
  if [[ ${KUBERNETES_SMOKE_NFTABLES:-false} == true ]]; then
    [[ ${KUBERNETES_SMOKE_SERVICE_PROXY:-false} == true ]] || { echo "Service routing is required for nftables." >&2; exit 1; }
    command -v nft >/dev/null || { echo "Missing required command nft" >&2; exit 1; }
  fi
  if [[ ${KUBERNETES_SMOKE_KUBECTL:-false} == true ]]; then
    [[ ${KUBERNETES_SMOKE_CLUSTER:-false} == true ]] || { echo "The isolated cluster is required for kubectl." >&2; exit 1; }
    for tool in openssl kubectl; do command -v "$tool" >/dev/null || { echo "Missing required command $tool" >&2; exit 1; }; done
  fi
  if [[ ${KUBERNETES_SMOKE_MULTINODE:-false} == true ]]; then
    [[ ${KUBERNETES_SMOKE_CLUSTER:-false} == true && -n ${KUBERNETES_SMOKE_CNI_BIN_DIR:-} ]] || {
      echo "The isolated cluster and CNI binaries are required for the multi-node check." >&2; exit 1;
    }
    for tool in nsenter sysctl openssl; do command -v "$tool" >/dev/null || { echo "Missing required command $tool" >&2; exit 1; }; done
    if [[ ${KUBERNETES_SMOKE_KUBECTL:-false} == true ]]; then
      echo "Run the single-node check for kubectl streaming." >&2; exit 1
    fi
    if [[ -n ${KUBERNETES_SMOKE_E2E_BINARY:-} && ! -x ${KUBERNETES_SMOKE_E2E_BINARY} ]]; then
      echo "The upstream e2e binary must be executable." >&2; exit 1
    fi
    if [[ -n ${KUBERNETES_SMOKE_GINKGO_BINARY:-} ]]; then
      [[ -n ${KUBERNETES_SMOKE_E2E_BINARY:-} && -x $KUBERNETES_SMOKE_GINKGO_BINARY ]] || {
        echo "Executable upstream e2e and Ginkgo binaries are required for parallel execution." >&2; exit 1;
      }
      [[ ${KUBERNETES_SMOKE_E2E_PROCS:-4} =~ ^[1-9][0-9]*$ ]] || {
        echo "The Ginkgo process count must be a positive integer." >&2; exit 1;
      }
    fi
    if [[ -n ${KUBERNETES_SMOKE_E2E_REPO_ROOT:-} && ! -d ${KUBERNETES_SMOKE_E2E_REPO_ROOT}/test/e2e/testing-manifests ]]; then
      echo "The upstream checkout must contain test/e2e/testing-manifests." >&2; exit 1
    fi
    if [[ -n ${KUBERNETES_SMOKE_ETCD_BINARY:-} && ! -x ${KUBERNETES_SMOKE_ETCD_BINARY} ]]; then
      echo "The etcd binary must be executable." >&2; exit 1
    fi
  fi
  if [[ "$privileged" == true ]]; then
    exec systemd-run --scope --quiet --property=Delegate=yes /bin/bash "$0" --scope
  fi
  exec systemd-run --user --scope --quiet --property=Delegate=yes /bin/bash "$0" --scope
fi

export DELEGATED_CGROUP="/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)"
if [[ "$DELEGATED_CGROUP" != /sys/fs/cgroup/*/run-*.scope ]] ||
   [[ "$privileged" == true && $(id -u) != 0 ]] ||
   [[ "$privileged" != true && $(id -u) == 0 ]]; then
  echo "A delegated systemd scope with the selected privileges is required." >&2
  exit 1
fi
mkdir "$DELEGATED_CGROUP/manager"
echo "$BASHPID" > "$DELEGATED_CGROUP/manager/cgroup.procs"

base=$(cd "${TMPDIR:-/tmp}" && pwd)
if [[ ${KUBERNETES_SMOKE_STATIC_STORAGE:-false} == true ]]; then
  base=$(cd /tmp && pwd -P)
fi
scratch=$(mktemp -d "$base/cluster-cri-smoke-XXXXXX")
if [[ ${KUBERNETES_SMOKE_CLUSTER:-false} == true && -z ${KUBERNETES_NODE_CONFIG_FILE:-} ]]; then
  cat > "$scratch/kubelet-config.yaml" <<'EOF'
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
failSwapOn: false
EOF
  export KUBERNETES_NODE_CONFIG_FILE="$scratch/kubelet-config.yaml"
fi
cleanup() {
  case "$scratch" in
    "$base"/cluster-cri-smoke-*) rm -rf -- "$scratch" ;;
  esac
}
trap cleanup EXIT
mkdir -p "$scratch/rootfs/bin" "$scratch/archive" "$scratch/cni/conf" "$scratch/cni/bin" "$scratch/spec"
cp /etc/resolv.conf "$scratch/resolv.conf"
cp "$(command -v busybox)" "$scratch/rootfs/bin/busybox"
ln -s busybox "$scratch/rootfs/bin/sh"
for applet in sleep mkdir httpd wget nslookup; do ln -s busybox "$scratch/rootfs/bin/$applet"; done
printf '#include <unistd.h>\nint main(void){for(;;) pause();}\n' > "$scratch/pause.c"
gcc -static -O2 -o "$scratch/rootfs/pause" "$scratch/pause.c"
tar --owner=0 --group=0 --numeric-owner -C "$scratch/rootfs" -cf "$scratch/archive/layer.tar" .
node --input-type=module - "$scratch" <<'NODE'
import { readFileSync, writeFileSync } from "node:fs";
import { createHash } from "node:crypto";
const dir = process.argv[2];
const hash = createHash("sha256").update(readFileSync(dir + "/archive/layer.tar")).digest("hex");
const architecture = { x64: "amd64", arm64: "arm64" }[process.arch];
if (!architecture) throw new Error("Unsupported image architecture " + process.arch);
writeFileSync(dir + "/archive/config.json", JSON.stringify({
  architecture, os: "linux", config: { Cmd: ["/pause"] },
  rootfs: { type: "layers", diff_ids: ["sha256:" + hash] },
}));
writeFileSync(dir + "/archive/manifest.json", JSON.stringify([{
  Config: "config.json", RepoTags: ["localhost/pause:local", "localhost/smoke:local"], Layers: ["layer.tar"],
}]));
NODE
tar -C "$scratch/archive" -cf "$scratch/image.tar" .
printf '#!/bin/sh\ncat >/dev/null\nprintf "{\\"cniVersion\\":\\"1.0.0\\"}"\n' > "$scratch/cni/bin/noop"
chmod +x "$scratch/cni/bin/noop"
pod_network=false
if [[ -n ${KUBERNETES_SMOKE_CNI_BIN_DIR:-} ]]; then
  for plugin in bridge host-local; do
    cp "$KUBERNETES_SMOKE_CNI_BIN_DIR/$plugin" "$scratch/cni/bin/$plugin"
  done
  if [[ -x "$KUBERNETES_SMOKE_CNI_BIN_DIR/portmap" ]]; then
    cp "$KUBERNETES_SMOKE_CNI_BIN_DIR/portmap" "$scratch/cni/bin/portmap"
  fi
  node --input-type=module - "$scratch" <<'NODE'
import { existsSync, writeFileSync } from "node:fs";
const dir = process.argv[2];
const plugins = [{
  type: "bridge", bridge: "smoke0", isGateway: true,
  ipMasq: false, ipam: { type: "host-local", subnet: "10.244.0.0/24", dataDir: dir + "/ipam",
    routes: [{ dst: "0.0.0.0/0" }] },
}];
if (existsSync(dir + "/cni/bin/portmap")) plugins.push({ type: "portmap", capabilities: { portMappings: true } });
writeFileSync(dir + "/cni/conf/10-network.conflist", JSON.stringify({
  cniVersion: "1.0.0", name: "isolated", plugins,
}));
NODE
  pod_network=true
else
  printf '{"cniVersion":"1.0.0","name":"isolated","type":"noop"}\n' > "$scratch/cni/conf/10-noop.conf"
fi

runtime_binary=$(command -v runc)
if [[ "$privileged" != true ]]; then
# Adapt the temporary runtime to a single-ID user namespace.
cat > "$scratch/runc-rootless" <<'RUNC'
#!/usr/bin/env bash
set -eu
bundle="$PWD"
previous=""
creating=false
for argument in "$@"; do
  if [[ "$argument" == create || "$argument" == run ]]; then creating=true; fi
  if [[ "$previous" == --bundle || "$previous" == -b ]]; then bundle="$argument"; fi
  previous="$argument"
done
bundle=$(realpath -m "$bundle")
if [[ "$creating" == true && "$bundle" != "$scratch/"* && "$bundle" != /run/* ]]; then
  echo "Runtime bundle is outside the isolated directories" >&2
  exit 1
fi
if [[ "$creating" == true && -f "$bundle/config.json" ]]; then
  node --input-type=module - "$bundle/config.json" <<'NODE'
import { readFileSync, writeFileSync } from "node:fs";
import { execFileSync } from "node:child_process";
const path = process.argv[2], spec = JSON.parse(readFileSync(path, "utf8"));
for (const mount of spec.mounts ?? []) {
  if (mount.destination === "/dev/pts") mount.options = mount.options.map((option) => option === "gid=5" ? "gid=0" : option);
}
const uts = (spec.linux?.namespaces ?? []).find((ns) => ns.type === "uts" && typeof ns.path === "string");
let sandboxHostname;
if (uts && !spec.hostname) {
  try {
    sandboxHostname = execFileSync("nsenter", ["--uts=" + uts.path, "cat", "/proc/sys/kernel/hostname"],
      { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }).trim();
  } catch {
    // Fall back to the sandbox name when the namespace cannot be entered.
  }
}
for (const ns of spec.linux?.namespaces ?? []) {
  if (["uts", "ipc"].includes(ns.type)) delete ns.path;
}
// A fresh UTS namespace needs the hostname that the sandbox normally supplies.
const podHostname = spec.annotations?.["io.kubernetes.cri.sandbox-name"];
if (!spec.hostname && uts && (sandboxHostname || (typeof podHostname === "string" && podHostname.length > 0))) {
  spec.hostname = sandboxHostname || podHostname;
}
writeFileSync(path, JSON.stringify(spec));
NODE
fi
exec "$SMOKE_RUNC" --rootless=true "$@"
RUNC
chmod +x "$scratch/runc-rootless"
runtime_binary="$scratch/runc-rootless"
fi
runc spec --bundle "$scratch/spec"
node --input-type=module - "$scratch/spec/config.json" <<'NODE'
import { readFileSync, writeFileSync } from "node:fs";
const path = process.argv[2], spec = JSON.parse(readFileSync(path, "utf8"));
spec.process.terminal = false;
// The sandbox supplies the Pod hostname through its UTS namespace.
delete spec.hostname;
writeFileSync(path, JSON.stringify(spec));
NODE
node --input-type=module - "$scratch/spec/config.json" <<'NODE'
import { readFileSync, writeFileSync } from "node:fs";
const path = process.argv[2], spec = JSON.parse(readFileSync(path, "utf8"));
spec.root.readonly = false;
writeFileSync(path, JSON.stringify(spec));
NODE
runtime_spec_config=
if [[ "$privileged" != true ]]; then
  runtime_spec_config="    base_runtime_spec = '$scratch/spec/config.json'"
fi
cat > "$scratch/config.toml" <<EOF
version = 3
disabled_plugins = ["io.containerd.nri.v1.nri"]
[plugins.'io.containerd.cri.v1.images']
  snapshotter = '$snapshotter'
  [plugins.'io.containerd.cri.v1.images'.pinned_images]
    sandbox = 'localhost/pause:local'
[plugins.'io.containerd.cri.v1.runtime']
  disable_apparmor = true
  restrict_oom_score_adj = true
  netns_mounts_under_state_dir = true
  [plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.runc]
    runtime_type = 'io.containerd.runc.v2'
$runtime_spec_config
  [plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.runc.options]
    BinaryName = '$runtime_binary'
  [plugins.'io.containerd.cri.v1.runtime'.cni]
    conf_dir = '$scratch/cni/conf'
    bin_dirs = ['$scratch/cni/bin']
    use_internal_loopback = true
EOF

export repo scratch pod_network snapshotter
export SMOKE_RUNC=$(command -v runc)
namespace_flags=(--mount --net --pid --fork --mount-proc)
if [[ "$privileged" != true ]]; then
  namespace_flags=(--user --map-root-user "${namespace_flags[@]}")
fi
unshare "${namespace_flags[@]}" /bin/bash -s <<'NAMESPACE'
set -euo pipefail
mount --make-rprivate /
mount --bind "$DELEGATED_CGROUP" /sys/fs/cgroup
mount -t tmpfs tmpfs /run
if [[ "$pod_network" == true ]]; then
  mount -t tmpfs tmpfs /var/lib
  mkdir -p /var/lib/cni
fi
mkdir -p /run/systemd/resolve
cp "$scratch/resolv.conf" /run/systemd/resolve/stub-resolv.conf
ip link set lo up
if [[ "${KUBERNETES_SMOKE_MULTINODE:-false}" == true ]]; then
  source "$repo/scripts/isolated-multinode.sh"
  exit 0
fi
if [[ "${KUBERNETES_SMOKE_SERVICE_PROXY:-false}" == true ]]; then
  # Supply an initial route so locally generated Service traffic reaches OUTPUT.
  ip route add 10.96.0.0/12 dev lo
  # Keep replies on the routed path when bridge netfilter is unavailable.
  iptables -t nat -A POSTROUTING -s 10.244.0.0/24 -d 10.244.0.0/24 -m conntrack --ctstate DNAT -j MASQUERADE
fi
containerd --config "$scratch/config.toml" --root "$scratch/root" --state "$scratch/state" \
  --address "$scratch/containerd.sock" > "$scratch/containerd.log" 2>&1 &
daemon=$!
stop_runtime() { kill "$daemon" 2>/dev/null || true; wait "$daemon" 2>/dev/null || true; }
trap stop_runtime EXIT
ready=false
for attempt in {1..60}; do
  if ctr --address "$scratch/containerd.sock" version >/dev/null 2>&1; then ready=true; break; fi
  sleep 0.2
done
if [[ "$ready" != true ]]; then tail -30 "$scratch/containerd.log" >&2; exit 1; fi
ctr --address "$scratch/containerd.sock" --namespace k8s.io images import --local --snapshotter "$snapshotter" "$scratch/image.tar"
cd "$repo"
if [[ "${KUBERNETES_SMOKE_CLUSTER:-false}" == true ]]; then
  ip link add smoke0 type bridge
  ip address add 10.244.0.1/24 dev smoke0
  ip link set smoke0 up
  export KUBERNETES_API_BIND=127.0.0.1 KUBERNETES_API_PORT=16443 KUBERNETES_API_TOKEN=smoke-token
  export KUBERNETES_API_SERVER=http://127.0.0.1:16443 KUBERNETES_STORAGE_BACKEND=memory KUBERNETES_LEADER_ELECTION=false
  export KUBERNETES_NODE_NAME=smoke-node KUBERNETES_RUNTIME_ENDPOINT="unix://$scratch/containerd.sock"
  export KUBERNETES_NODE_POD_DATA_DIRECTORY="$scratch/pods" KUBERNETES_NODE_POD_LOGS_DIRECTORY="$scratch/logs"
  mkdir -p "$scratch/system-logs"
  export KUBERNETES_NODE_SYSTEM_LOGS_DIRECTORY="$scratch/system-logs"
  export KUBERNETES_NODE_POD_RESYNC_INTERVAL_MS=5000
  export KUBERNETES_NODE_STATS_ADDRESS=127.0.0.1
  if [[ "${KUBERNETES_SMOKE_KUBECTL:-false}" == true ]]; then
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
      -addext subjectAltName=IP:127.0.0.1 -keyout "$scratch/api.key" -out "$scratch/api.crt" >/dev/null 2>&1
    export KUBERNETES_TLS_CERT_FILE="$scratch/api.crt" KUBERNETES_TLS_KEY_FILE="$scratch/api.key"
    export NODE_EXTRA_CA_CERTS="$scratch/api.crt" KUBERNETES_SMOKE_API_CA="$scratch/api.crt"
    export KUBERNETES_API_SERVER=https://127.0.0.1:16443
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=smoke-node \
      -addext subjectAltName=IP:10.244.0.1 -keyout "$scratch/node.key" -out "$scratch/node.crt" >/dev/null 2>&1
    export KUBERNETES_NODE_STATS_ADDRESS=10.244.0.1 KUBERNETES_NODE_STATS_BEARER_TOKEN=smoke-token
    export KUBERNETES_NODE_STATS_TLS_CERT_FILE="$scratch/node.crt" KUBERNETES_NODE_STATS_TLS_KEY_FILE="$scratch/node.key"
    export KUBERNETES_API_NODE_SCHEME=https KUBERNETES_API_NODE_BEARER_TOKEN=smoke-token KUBERNETES_API_NODE_TLS_CA_FILE="$scratch/node.crt"
    export KUBERNETES_API_NODE_PREFERRED_ADDRESS_TYPES=InternalIP
  fi
  export KUBERNETES_NODE_EVICTION_HARD='{"memory.available":"1Mi","nodefs.available":"1Mi","nodefs.inodesFree":"1","imagefs.available":"1Mi","imagefs.inodesFree":"1"}'
  export KUBERNETES_NODE_IMAGE_GC_HIGH_THRESHOLD_PERCENT=100 KUBERNETES_NODE_IMAGE_GC_LOW_THRESHOLD_PERCENT=99
  if [[ "${KUBERNETES_SMOKE_NFTABLES:-false}" == true ]]; then
    export KUBERNETES_SERVICE_PROXY_MODE=nftables KUBERNETES_NETWORK_POLICY_MODE=nftables
  fi
  processes=()
  stop_cluster() {
    for ((index=${#processes[@]}-1; index>=0; index--)); do kill "${processes[index]}" 2>/dev/null || true; done
    for pid in "${processes[@]}"; do
      for attempt in {1..100}; do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
      if kill -0 "$pid" 2>/dev/null; then kill -KILL "$pid" 2>/dev/null || true; fi
      wait "$pid" 2>/dev/null || true
    done
    stop_runtime
  }
  trap stop_cluster EXIT
  node --import tsx src/main.ts > "$scratch/control-plane.log" 2>&1 &
  processes+=("$!")
  ready=false
  for attempt in {1..120}; do
    if node --input-type=module -e 'const r=await fetch(process.env.KUBERNETES_API_SERVER+"/readyz"); if(!r.ok) process.exit(1)' >/dev/null 2>&1; then ready=true; break; fi
    sleep 0.25
  done
  if [[ "$ready" != true ]]; then tail -60 "$scratch/control-plane.log" >&2; exit 1; fi
  node --import tsx src/node/main.ts > "$scratch/node.log" 2>&1 &
  processes+=("$!")
  node --import tsx src/node/service-proxy-main.ts > "$scratch/proxy.log" 2>&1 &
  processes+=("$!")
  if ! KUBERNETES_TEST_CLUSTER_ENDPOINT="$KUBERNETES_API_SERVER" \
    KUBERNETES_TEST_CLUSTER_KUBECTL="${KUBERNETES_SMOKE_KUBECTL:-false}" TMPDIR="$scratch" \
    "$repo/node_modules/.bin/tsx" --test tests/isolated-cluster-conformance.test.ts; then
    for log in control-plane node proxy; do echo "--- $log ---" >&2; tail -60 "$scratch/$log.log" >&2; done
    exit 1
  fi
  exit 0
fi
if ! KUBERNETES_TEST_CRI_ENDPOINT="unix://$scratch/containerd.sock" KUBERNETES_TEST_CRI_IMAGE="localhost/smoke:local" \
  KUBERNETES_TEST_CRI_POD_NETWORK="$pod_network" \
  KUBERNETES_TEST_CRI_ISOLATED_PROXY="${KUBERNETES_SMOKE_SERVICE_PROXY:-false}" \
  KUBERNETES_TEST_CRI_ISOLATED_POLICY="${KUBERNETES_SMOKE_NETWORK_POLICY:-false}" \
  KUBERNETES_TEST_CRI_ISOLATED_DNS="${KUBERNETES_SMOKE_CLUSTER_DNS:-false}" \
  KUBERNETES_TEST_CRI_ISOLATED_NFTABLES="${KUBERNETES_SMOKE_NFTABLES:-false}" \
  TMPDIR="$scratch" "$repo/node_modules/.bin/tsx" --test tests/real-cri-conformance.test.ts; then
  tail -40 "$scratch/containerd.log" >&2
  exit 1
fi
NAMESPACE
