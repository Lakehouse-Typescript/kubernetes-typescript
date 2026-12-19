import hashlib
import importlib.util
import io
import json
import tarfile
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.request import Request, urlopen


spec = importlib.util.spec_from_file_location(
    "smoke_registry", Path(__file__).resolve().parents[1] / "smoke_registry.py"
)
registry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(registry)


def image_archive(path, reference):
    def descriptor(data):
        return {"digest": "sha256:" + hashlib.sha256(data).hexdigest(), "size": len(data)}

    config, layer = b'{"architecture":"amd64"}', b"layer contents"
    manifest = json.dumps({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": descriptor(config),
        "layers": [descriptor(layer)],
    }).encode()
    index = json.dumps({"schemaVersion": 2, "manifests": [{
        **descriptor(manifest), "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "annotations": {"org.opencontainers.image.ref.name": reference},
    }]}).encode()
    with tarfile.open(path, "w") as archive:
        for name, data in [("index.json", index), *[
            ("blobs/" + descriptor(data)["digest"].replace(":", "/"), data) for data in (config, layer, manifest)
        ]]:
            member = tarfile.TarInfo(name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
    return descriptor(manifest)["digest"], descriptor(layer)["digest"], layer


class SmokeRegistryTests(unittest.TestCase):
    def test_serves_tag_digest_and_ranges(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "image.tar"
            manifest, digest, layer = image_archive(path, "registry.k8s.io/e2e-test-images/example:1")
            server = ThreadingHTTPServer(("127.0.0.1", 0), registry.handler_for(registry.ArchiveRegistry([path])))
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:
                base = f"http://127.0.0.1:{server.server_port}/v2/e2e-test-images/example"
                for reference in ("1", manifest):
                    with urlopen(base + "/manifests/" + reference) as response:
                        self.assertEqual(response.headers["Docker-Content-Digest"], manifest)
                with urlopen(Request(base + "/blobs/" + digest, headers={"Range": "bytes=2-5"})) as response:
                    self.assertEqual(response.status, 206)
                    self.assertEqual(response.read(), layer[2:6])
            finally:
                server.shutdown()
                server.server_close()
                thread.join()

    def test_requires_kubernetes_registry_references(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "image.tar"
            image_archive(path, "example.invalid/image:1")
            with self.assertRaises(ValueError):
                registry.ArchiveRegistry([path])


if __name__ == "__main__":
    unittest.main()
