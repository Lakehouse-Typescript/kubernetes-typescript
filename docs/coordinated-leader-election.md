# Coordinated leader election

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Coordinated leader election lets scheduler and controller manager replicas
select a leader by emulation version. The API server runs the election
controller and the replicas maintain their own LeaseCandidates.

Enable the feature on each control plane instance:

```sh
KUBERNETES_FEATURE_GATES=CoordinatedLeaderElection=true
KUBERNETES_RUNTIME_CONFIG=coordination.k8s.io/v1beta1=true
```

The gate defaults to false. Use a distinct
`KUBERNETES_LEADER_ELECTION_IDENTITY` for each replica when setting it
explicitly. Replicas for the same component share the Lease name and namespace.
The scheduler and controller manager publish separate candidate identities.

The `OldestEmulationVersion` strategy prefers the lowest emulation version,
then the lowest binary version, then the earliest candidate creation time.
The controller requests a renewal from candidates during an election. When a
more suitable candidate is available, it marks the current Lease with a
preferred holder. The current leader stops renewing and drains its work before
the next leader begins.

Candidates renew every five minutes and respond to election requests.
Candidates whose renewal is older than 30 minutes are eligible for cleanup.
The emulation version follows `KUBERNETES_EMULATION_VERSION`; the binary
version is the implementation's Kubernetes version.
