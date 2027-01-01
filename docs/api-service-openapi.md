# APIService OpenAPI discovery

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Registered APIService backends contribute their group and version paths to the
cluster OpenAPI documents. The API server combines the paths and their schemas,
renaming conflicting definitions and updating references as needed.

Backends that publish OpenAPI v2 can also contribute an OpenAPI v3 document.
The conversion carries request bodies, response media types, parameters,
security schemes, and Kubernetes schema extensions into the v3 representation.
Integer or string fields are published with both supported types.

The API server caches downloaded documents and uses backend ETags when
refreshing v2 content. It retains the last available document during a temporary
backend outage.
