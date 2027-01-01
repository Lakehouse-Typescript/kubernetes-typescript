# IPVS Service proxy

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Set `KUBERNETES_SERVICE_PROXY_MODE=ipvs` on a Linux node to use the IPVS
backend. It reconciles ClusterIP, ExternalIP, LoadBalancer, and NodePort
virtual services for IPv4 and IPv6. TCP, UDP, and SCTP use the same endpoint
selection and health checks as the other Service proxy modes.

The node needs the IPVS kernel module, the `ip` and `modprobe` commands,
Python 3, and the iptables and ip6tables save and restore commands. The
process needs permission to manage network interfaces, netfilter rules, and
the relevant kernel settings. Python transports generic netlink frames;
Service and destination reconciliation runs in TypeScript.

The backend creates the `kts-ipvs0` dummy interface for Service VIPs and
keeps an ownership record in
`/var/lib/kubernetes-typescript/service-proxy/ipvs-state.json`. The record
allows reconciliation to resume after a restart and protects virtual services
owned by other processes. Set
`KUBERNETES_SERVICE_PROXY_IPVS_STATE_DIRECTORY` to change the directory.

When two Services claim the same address, protocol, and port, or another
process already owns that virtual service, the proxy logs the conflict, skips
that entry, and keeps programming all other Services.

The default scheduler is `rr`. Set
`KUBERNETES_SERVICE_PROXY_IPVS_SCHEDULER` to a kernel IPVS scheduler name.
Set `KUBERNETES_SERVICE_PROXY_IPVS_STRICT_ARP=true` to apply strict ARP
settings. The `KUBERNETES_SERVICE_PROXY_IPVS_IP`,
`KUBERNETES_SERVICE_PROXY_IPVS_PYTHON`, and
`KUBERNETES_SERVICE_PROXY_IPVS_MODPROBE` variables select host command paths.

For newer Linux clusters, nftables is the upstream recommended Service proxy
mode. See [Service traffic distribution](service-traffic.md) for endpoint
selection.
