import hashlib
import importlib.util
import io
import json
import tarfile
import tempfile
import unittest
from pathlib import Path


spec = importlib.util.spec_from_file_location(
    "prepare_conformance_images", Path(__file__).resolve().parents[1] / "prepare-conformance-images.py"
)
prepare = importlib.util.module_from_spec(spec)
spec.loader.exec_module(prepare)


def image_archive(path, image, corrupt=False):
    def descriptor(data):
        return {"digest": "sha256:" + hashlib.sha256(data).hexdigest(), "size": len(data)}

    config = json.dumps({"os": "linux", "architecture": "amd64"}).encode()
    layer = b"layer contents"
    manifest = json.dumps({"schemaVersion": 2, "config": descriptor(config), "layers": [descriptor(layer)]}).encode()
    digest = descriptor(manifest)["digest"]
    index = json.dumps({"schemaVersion": 2, "manifests": [{
        **descriptor(manifest), "annotations": {"org.opencontainers.image.ref.name": image},
    }]}).encode()
    files = [("oci-layout", b'{"imageLayoutVersion":"1.0.0"}'), ("index.json", index)]
    for data in (config, layer, manifest):
        name = "blobs/" + descriptor(data)["digest"].replace(":", "/")
        files.append((name, b"x" * len(data) if corrupt and data == layer else data))
    with tarfile.open(path, "w") as archive:
        for name, data in files:
            member = tarfile.TarInfo(name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
    return digest


class PrepareConformanceImagesTests(unittest.TestCase):
    def test_verifies_reference_platform_and_blob_contents(self):
        image = "registry.k8s.io/e2e-test-images/example:1"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "example.tar"
            digest = image_archive(path, image)
            prepare.verify_archive(path, image, digest, "amd64")
            for reference, platform in ((image + "2", "amd64"), (image, "arm64")):
                with self.assertRaises(ValueError):
                    prepare.verify_archive(path, reference, digest, platform)
            image_archive(path, image, corrupt=True)
            with self.assertRaisesRegex(ValueError, "digest mismatch"):
                prepare.verify_archive(path, image, digest, "amd64")

    def test_reuses_verified_archives_and_rejects_duplicate_entries(self):
        image = "registry.k8s.io/e2e-test-images/example:1"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "e2e-test-images_example-1.oci.tar"
            digest = image_archive(path, image)
            entry = {"image": image, "manifestDigest": digest}
            catalog = root / "catalog.json"
            catalog.write_text(json.dumps({"platform": "linux/amd64", "images": [entry]}))
            self.assertEqual(prepare.prepare_images(catalog, root), [path])
            catalog.write_text(json.dumps({"platform": "linux/amd64", "images": [entry, entry]}))
            with self.assertRaisesRegex(ValueError, "duplicate archive"):
                prepare.prepare_images(catalog, root)


if __name__ == "__main__":
    unittest.main()
