#!/usr/bin/env python3
"""Prepare and verify the public images used by the v1.37 conformance fixture."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path


SCRIPT_DIR = Path(__file__).resolve().parent
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
IMAGE = re.compile(r"registry\.k8s\.io/[a-z0-9./_-]+:[a-zA-Z0-9_.-]+")


def verify_archive(path, image, digest, architecture):
    """Verify the reference, platform and every content-addressed blob in an OCI archive."""
    if not DIGEST.fullmatch(digest):
        raise ValueError(f"invalid manifest digest for {image}")
    with tarfile.open(path, "r:") as archive:
        members = {}
        for member in archive:
            if member.name in members:
                raise ValueError(f"duplicate archive member {member.name}")
            members[member.name] = member

        def read(name):
            member = members.get(name)
            if member is None or not member.isfile():
                raise ValueError(f"missing archive member {name}")
            return archive.extractfile(member)

        def blob(descriptor, parse=False):
            value = descriptor.get("digest", "")
            if not DIGEST.fullmatch(value):
                raise ValueError(f"invalid blob digest {value}")
            name = "blobs/" + value.replace(":", "/", 1)
            if name not in members or members[name].size != descriptor.get("size"):
                raise ValueError(f"blob size differs from its descriptor for {value}")
            with read(name) as stream:
                if parse:
                    data = stream.read()
                    actual = hashlib.sha256(data).hexdigest()
                else:
                    actual = hashlib.file_digest(stream, "sha256").hexdigest()
            if "sha256:" + actual != value:
                raise ValueError(f"blob digest mismatch for {value}")
            return json.loads(data) if parse else None

        with read("oci-layout") as stream:
            if json.load(stream).get("imageLayoutVersion") != "1.0.0":
                raise ValueError("unsupported OCI image layout")
        with read("index.json") as stream:
            index = json.load(stream)
        manifests = index.get("manifests", [])
        if len(manifests) != 1:
            raise ValueError(f"expected one platform manifest for {image}")
        descriptor = manifests[0]
        if (descriptor.get("digest") != digest or
                descriptor.get("annotations", {}).get("org.opencontainers.image.ref.name") != image):
            raise ValueError(f"archive reference or manifest differs from the catalog for {image}")
        manifest = blob(descriptor, parse=True)
        if manifest.get("schemaVersion") != 2:
            raise ValueError("unsupported image manifest")
        config = blob(manifest["config"], parse=True)
        if config.get("os") != "linux" or config.get("architecture") != architecture:
            raise ValueError(f"archive platform differs from the catalog for {image}")
        for layer in manifest["layers"]:
            blob(layer)


def prepare_images(catalog_path, output_dir):
    catalog = json.loads(catalog_path.read_text())
    platform = catalog["platform"]
    if platform not in ("linux/amd64", "linux/arm64"):
        raise ValueError(f"unsupported platform {platform}")
    architecture = platform.split("/")[1]
    images = catalog["images"]
    output_dir.mkdir(parents=True, exist_ok=True)
    paths = []
    seen = set()
    for entry in images:
        image, digest = entry["image"], entry["manifestDigest"]
        if not IMAGE.fullmatch(image) or not DIGEST.fullmatch(digest):
            raise ValueError(f"invalid catalog entry {image}")
        name = image.removeprefix("registry.k8s.io/").replace("/", "_").replace(":", "-") + ".oci.tar"
        if name in seen:
            raise ValueError(f"duplicate archive name {name}")
        seen.add(name)
        path = output_dir / name
        if path.exists():
            verify_archive(path, image, digest, architecture)
        else:
            print(f"Preparing {image}", file=sys.stderr, flush=True)
            with tempfile.TemporaryDirectory(dir=output_dir) as temporary:
                staged = Path(temporary) / name
                subprocess.run([sys.executable, str(SCRIPT_DIR / "pull-smoke-image.py"), image, str(staged),
                                "--arch", architecture, "--manifest-digest", digest], check=True)
                verify_archive(staged, image, digest, architecture)
                os.link(staged, path)
        paths.append(path.resolve())
    return paths


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output_dir", type=Path)
    parser.add_argument("--catalog", type=Path, default=SCRIPT_DIR / "conformance-images-v1.37.json")
    args = parser.parse_args()
    try:
        paths = prepare_images(args.catalog, args.output_dir)
    except (OSError, ValueError, KeyError, tarfile.TarError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"Image preparation failed: {error}\n")
    print(":".join(map(str, paths)))


if __name__ == "__main__":
    main()
