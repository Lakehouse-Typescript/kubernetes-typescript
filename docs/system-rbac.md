# System RBAC

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The API server creates the Kubernetes bootstrap ClusterRoles, ClusterRoleBindings, Roles, and RoleBindings at startup. The catalog follows Kubernetes v1.37 and supports the 1.36 and 1.37 emulation versions. Generic workload and composite PodGroup settings select the corresponding policy rules and controller identities.

Controller roles are bound to their individual ServiceAccounts in `kube-system`. The catalog also includes the standard component identities, namespace-scoped leader-election and authentication-reader bindings, and the sources for the `admin`, `edit`, and `view` aggregation roles.

## Reconciliation

Existing bootstrap roles receive missing permissions and aggregation selectors. Existing bindings receive missing subjects. Additional permissions, subjects, labels, and annotations are retained. Set `rbac.authorization.kubernetes.io/autoupdate` to `false` on a role or binding to manage it manually.

An unprotected binding whose role reference differs from its bootstrap definition is recreated with the expected reference and subjects. The server removes the older, automatically created `system:nodes` bindings for the bundled DNS and network-policy roles when they match the original bootstrap metadata and subject.

## Bundled node services

The `system:dns` and `system:node-network-policy` ClusterRoles provide the reads used by the bundled services. Bind them to a dedicated ServiceAccount and configure its credential with `KUBERNETES_NODE_NETWORK_API_TOKEN`. The standard `system:kube-dns` binding remains associated with the `kube-system/kube-dns` ServiceAccount.

The bundled `system:node-runtimeclass` and `system:node-cluster-trust-bundle` roles retain their node group bindings for existing installations. Node authorization also provides the corresponding reads.

## Catalog maintenance

The catalog comes from the Kubernetes [bootstrap policies](https://github.com/kubernetes/kubernetes/tree/v1.37.0/plugin/pkg/auth/authorizer/rbac/bootstrappolicy). Run `node scripts/generate-rbac-bootstrap.mjs` from the repository with Go 1.26 and Node.js to regenerate it. The generator uses the pinned Kubernetes modules in `scripts/rbac-bootstrap`.
