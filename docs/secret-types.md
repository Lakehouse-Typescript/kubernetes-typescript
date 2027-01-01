# Secret types

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The API supports the Kubernetes v1.37 Secret types. An omitted type defaults
to `Opaque`. Custom types can use a qualified name for their own consumers.

| Type | Required data or metadata |
| --- | --- |
| `kubernetes.io/service-account-token` | The `kubernetes.io/service-account.name` annotation |
| `kubernetes.io/dockercfg` | `.dockercfg` containing JSON configuration |
| `kubernetes.io/dockerconfigjson` | `.dockerconfigjson` containing JSON configuration |
| `kubernetes.io/basic-auth` | At least one of `username` and `password` |
| `kubernetes.io/ssh-auth` | A nonempty `ssh-privatekey` |
| `kubernetes.io/tls` | `tls.crt` and `tls.key` |

Use `data` for base64-encoded values or `stringData` for UTF-8 values.
When both contain a key, `stringData` supplies its value. The API returns
the resulting values through `data` and validates the Secret after mutating
admission. Set `immutable: true` to preserve its data on subsequent updates.
