import hashlib
import http.client
import io
import json
import tarfile
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path

from smoke_registry import ArchiveRegistry, handler_for


def write_archive(path, corrupt=False):
    blobs = {}

    def blob(data):
        digest = "sha256:" + hashlib.sha256(data).hexdigest()
        blobs[digest] = data
        return {"digest": digest, "size": len(data)}

    config = blob(b'{"architecture":"amd64","os":"linux"}')
    layer = blob(b"layer contents")
    media = "application/vnd.oci.image.manifest.v1+json"
    manifest = blob(json.dumps({"schemaVersion": 2, "mediaType": media, "config": config, "layers": [layer]}).encode())
    index = json.dumps({"schemaVersion": 2, "manifests": [{
        **manifest, "mediaType": media, "annotations": {"org.opencontainers.image.ref.name": "registry.k8s.io/test/image:v1"},
    }]}).encode()
    if corrupt:
        blobs[manifest["digest"]] = b"invalid"
    with tarfile.open(path, "w") as archive:
        for name, data in [("index.json", index), *[
            ("blobs/" + digest.replace(":", "/", 1), data) for digest, data in blobs.items()
        ]]:
            member = tarfile.TarInfo(name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
    return manifest["digest"], layer["digest"]


class SmokeRegistryTest(unittest.TestCase):
    def test_read_only_manifest_and_blob_requests(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "image.tar"
            manifest, layer = write_archive(path)
            registry = ArchiveRegistry([path])
            with ThreadingHTTPServer(("127.0.0.1", 0), handler_for(registry)) as server:
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    def request(method, route, headers=None):
                        connection = http.client.HTTPConnection(*server.server_address)
                        connection.request(method, route, headers=headers or {})
                        response = connection.getresponse()
                        result = response.status, dict(response.getheaders()), response.read()
                        connection.close()
                        return result

                    status, headers, body = request("HEAD", "/v2/test/image/manifests/v1?ns=registry.k8s.io")
                    self.assertEqual((status, headers["Docker-Content-Digest"], body), (200, manifest, b""))
                    self.assertEqual(request("GET", "/v2/test/image/manifests/" + manifest)[0], 200)
                    status, headers, body = request("GET", "/v2/test/image/blobs/" + layer, {"Range": "bytes=0-4"})
                    self.assertEqual((status, headers["Content-Range"], body), (206, "bytes 0-4/14", b"layer"))
                    self.assertEqual(request("GET", "/v2/other/blobs/" + layer)[0], 404)
                    self.assertEqual(request("GET", "/v2/test/image/blobs/" + layer, {"Range": "bytes=99-"})[0], 416)
                finally:
                    server.shutdown()
                    thread.join()

    def test_rejects_invalid_manifest_digest(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "image.tar"
            write_archive(path, corrupt=True)
            with self.assertRaisesRegex(ValueError, "digest mismatch"):
                ArchiveRegistry([path])
