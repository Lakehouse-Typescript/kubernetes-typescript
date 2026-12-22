# Kubernetes v1.37 API definitions

`conformance.json` contains the specification names from the Kubernetes v1.37.0
conformance catalog. Its source and license are recorded in the file. Regenerate
it with `node scripts/generate-conformance-manifest.mjs /path/to/conformance.yaml`
using the matching upstream release.

The OpenAPI v2 document is sourced from the Kubernetes release-1.37 branch:

https://raw.githubusercontent.com/kubernetes/kubernetes/release-1.37/api/openapi-spec/swagger.json

The OpenAPI v3 group/version documents in `openapi-v3/` are sourced from:

https://github.com/kubernetes/kubernetes/tree/release-1.37/api/openapi-spec/v3

The resource catalog and versioned schema indexes are generated from the bundled
OpenAPI documents. The indexes provide compact startup lookups and allow individual
v2 and v3 schemas to be loaded on demand. The v3 index contains a directory and
an offset file covering the bundled group documents.
Regenerate them with `npm run generate:resource-catalog` or check them with
`node --import tsx scripts/generate-resource-catalog.mjs --check`.

OpenAPI v2 protobuf responses use the gnostic-models v0.7.0 contract in
`../gnostic/openapi-v2.proto`:

https://github.com/google/gnostic-models/blob/v0.7.0/openapiv2/OpenAPIv2.proto

The KMS v2 gRPC service definition in `kms-v2/service.proto` is sourced from:

https://github.com/kubernetes/kms/tree/release-1.37/apis/v2

The KMS v2 encrypted storage object definition in `kms-v2/encrypted-object.proto` is sourced from:

https://github.com/kubernetes/apiserver/tree/release-1.37/pkg/storage/value/encrypt/envelope/kmsv2/v2

The CRI v1 runtime and image service definition in `cri-api/runtime/v1/api.proto` is sourced from:

https://github.com/kubernetes/cri-api/blob/v0.37.0/pkg/apis/runtime/v1/api.proto

The Konnectivity client proxy service definition in `konnectivity-client/proto/client/client.proto` is sourced from:

https://github.com/kubernetes/kubernetes/blob/release-1.37/vendor/sigs.k8s.io/apiserver-network-proxy/konnectivity-client/proto/client/client.proto

The Kubernetes Protobuf catalog combines the generated protocol definitions and
JSON field tags from the v0.37.0 Go modules for `api`, `apimachinery`,
`apiextensions-apiserver`, `kube-aggregator`, and `metrics`. The catalog includes
the resource kinds from the versioned OpenAPI definitions.

The JSON timestamp catalog is derived from the Protobuf message graph and JSON
field names. It retains reachable plans using numeric references. The Protobuf
generator updates it alongside the wire catalog. Run
`node scripts/generate-kubernetes-json-times.mjs --check` to verify it.
The capability index provides supported kinds and streamable lists through a
compact lookup. Verify it with
`node scripts/generate-kubernetes-protobuf-index.mjs --check`.

The table column catalog follows the Kubernetes v1.37 server printers and
uses descriptions from the vendored OpenAPI document. Regenerate it with
`node scripts/generate-table-columns.mjs`.

To regenerate the catalog, download those modules and run the generator from
the repository root.

```sh
go mod download k8s.io/api@v0.37.0 k8s.io/apimachinery@v0.37.0 \
  k8s.io/apiextensions-apiserver@v0.37.0 k8s.io/kube-aggregator@v0.37.0 \
  k8s.io/metrics@v0.37.0
node scripts/generate-kubernetes-protobuf.mjs
```

The wire fixtures in `tests/fixtures/kubernetes-protobuf.json` are produced by
the upstream Go marshaling and JSON implementations using
`scripts/generate-protobuf-fixtures.go`.

Together, these upstream definitions supply the versioned API, schema, KMS, CRI, and Konnectivity protocol contracts used by discovery, request validation, OpenAPI publication, storage encryption, runtime integration, and OIDC egress routing. The Kubernetes project distributes its source under Apache License 2.0; the license text is included in `LICENSE`.
