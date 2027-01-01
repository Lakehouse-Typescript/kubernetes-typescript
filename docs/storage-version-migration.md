# Storage version migration

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Changing a CRD's storage version affects subsequent writes. Existing objects
remain readable through served versions, with defaults from their stored
schema applied before conversion. Reads prune fields using the stored and
requested schemas, while validation runs on writes. The CRD's `status.storedVersions` records
the versions that have been used for storage.

To move existing objects to the current storage version, create a
`StorageVersionMigration` for the resource:

```yaml
apiVersion: storagemigration.k8s.io/v1
kind: StorageVersionMigration
metadata:
  name: crontabs-migration
spec:
  resource:
    group: example.com
    resource: crontabs
```

The controller records a resource version, reads the collection in pages,
and rewrites objects at or before that version. Objects updated during the
migration already use the current storage configuration. The controller
reports progress through the migration's `Running`, `Succeeded`, and `Failed`
conditions. After success, it updates the CRD's `status.storedVersions` when
the CRD generation still matches the one observed at the start. If the CRD
changes during migration, create a new migration to record the latest version.

The controller runs by default. Set `KUBERNETES_STORAGE_VERSION_MIGRATOR=false`
to disable the controller. Storage migrations also rewrite objects
through the current encryption configuration.

See [Kubernetes storage version migration](https://kubernetes.io/docs/tasks/manage-kubernetes-objects/storage-version-migration/)
for the API workflow.
