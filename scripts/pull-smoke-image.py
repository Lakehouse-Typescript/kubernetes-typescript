#!/usr/bin/env python3
"""Download a public Kubernetes test image into a single-platform OCI archive."""

import argparse
import hashlib
import json
import platform
import re
import subprocess
import tarfile
import tempfile
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("image")
    parser.add_argument("archive", type=Path)
    parser.add_argument("--arch", choices=["amd64", "arm64"], default={
        "x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine()))
    parser.add_argument("--manifest-digest", help="pin the Linux platform manifest by SHA-256 digest")
    args = parser.parse_args()
    match = re.fullmatch(r"registry\.k8s\.io/([a-z0-9./_-]+):([a-zA-Z0-9_.-]+)", args.image)
    if not match or not args.arch:
        parser.error("provide a tagged registry.k8s.io image and a supported architecture")
    repository, tag = match.groups()
    if any(part in ("", ".", "..") for part in repository.split("/")) or args.archive.exists():
        parser.error("provide a valid repository and a new archive path")
    if args.manifest_digest and not re.fullmatch(r"sha256:[0-9a-f]{64}", args.manifest_digest):
        parser.error("provide a SHA-256 manifest digest")
    base = "https://registry.k8s.io/v2/" + repository
    accept = ",".join([
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.oci.image.manifest.v1+json",
        "application/vnd.docker.distribution.manifest.v2+json",
    ])
    with tempfile.TemporaryDirectory() as temporary:
        directory = Path(temporary)

        def download(url, path, expected=None):
            subprocess.run(["curl", "--fail", "--silent", "--show-error", "--location",
                            "--retry", "2", "--header", "Accept: " + accept,
                            "--output", str(path), url], check=True)
            if expected:
                algorithm, digest = expected.split(":", 1)
                if algorithm != "sha256" or not re.fullmatch("[0-9a-f]{64}", digest):
                    raise ValueError("unsupported digest " + expected)
                with path.open("rb") as stream:
                    actual = hashlib.file_digest(stream, "sha256").hexdigest()
                if actual != digest:
                    raise ValueError("digest mismatch for " + expected)
            return path

        reference = args.manifest_digest or tag
        manifest_path = download(base + "/manifests/" + reference, directory / "manifest", args.manifest_digest)
        manifest = json.loads(manifest_path.read_bytes())
        if "manifests" in manifest:
            if args.manifest_digest:
                raise ValueError("the pinned digest must identify a platform manifest")
            descriptor = next((item for item in manifest["manifests"]
                               if item.get("platform", {}).get("os") == "linux"
                               and item.get("platform", {}).get("architecture") == args.arch), None)
            if descriptor is None:
                raise ValueError("image has no matching Linux platform")
            manifest_path = download(base + "/manifests/" + descriptor["digest"],
                                     directory / "manifest", descriptor["digest"])
            manifest = json.loads(manifest_path.read_bytes())
        raw = manifest_path.read_bytes()
        digest = "sha256:" + hashlib.sha256(raw).hexdigest()
        manifest_descriptor = {
            "mediaType": manifest["mediaType"], "digest": digest, "size": len(raw),
            "annotations": {"org.opencontainers.image.ref.name": args.image},
            "platform": {"os": "linux", "architecture": args.arch},
        }
        files = {digest: manifest_path}
        for item in [manifest["config"], *manifest["layers"]]:
            digest = item["digest"]
            if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
                raise ValueError("unsupported digest " + digest)
            if digest in files:
                continue
            path = directory / digest.replace(":", "-")
            files[digest] = download(base + "/blobs/" + digest, path, digest)
        config = json.loads(files[manifest["config"]["digest"]].read_bytes())
        if config.get("os") != "linux" or config.get("architecture") != args.arch:
            raise ValueError("image configuration does not match the requested Linux platform")
        (directory / "oci-layout").write_text('{"imageLayoutVersion":"1.0.0"}')
        (directory / "index.json").write_text(json.dumps({
            "schemaVersion": 2, "manifests": [manifest_descriptor]}))
        with tarfile.open(args.archive, mode="x") as archive:
            for name in ["oci-layout", "index.json"]:
                archive.add(directory / name, arcname=name)
            for digest, path in files.items():
                archive.add(path, arcname="blobs/" + digest.replace(":", "/", 1))


if __name__ == "__main__":
    main()
