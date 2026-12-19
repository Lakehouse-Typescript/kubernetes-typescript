#!/usr/bin/env python3
"""Serve explicitly supplied OCI test archives as a read-only registry mirror."""

import argparse
import hashlib
import json
import re
import tarfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit

DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
REFERENCE = re.compile(r"registry\.k8s\.io/([a-z0-9][a-z0-9./_-]*):([a-zA-Z0-9_.-]+)")


class ArchiveRegistry:
    def __init__(self, archives):
        self.manifests = {}
        self.blobs = {}
        for path in archives:
            self.add_archive(Path(path))

    def add_archive(self, path):
        with tarfile.open(path, "r:") as archive:
            members = {}
            for member in archive:
                name = str(PurePosixPath(member.name))
                if member.isfile() and (name == "index.json" or re.fullmatch(r"blobs/sha256/[0-9a-f]{64}", name)):
                    if name in members:
                        raise ValueError("duplicate archive member " + name)
                    members[name] = member
            if "index.json" not in members:
                raise ValueError("OCI archive has no index")
            with archive.extractfile(members["index.json"]) as stream:
                index = json.load(stream)
            for descriptor in index.get("manifests", []):
                reference = descriptor.get("annotations", {}).get("org.opencontainers.image.ref.name", "")
                match = REFERENCE.fullmatch(reference)
                if not match:
                    raise ValueError("expected a tagged registry.k8s.io image reference")
                repository, tag = match.groups()
                if any(part in ("", ".", "..") for part in repository.split("/")):
                    raise ValueError("invalid repository")
                digest = descriptor.get("digest", "")
                if not DIGEST.fullmatch(digest):
                    raise ValueError("invalid manifest digest")
                manifest_member = members.get("blobs/" + digest.replace(":", "/", 1))
                if manifest_member is None:
                    raise ValueError("missing manifest " + digest)
                with archive.extractfile(manifest_member) as stream:
                    raw = stream.read()
                if "sha256:" + hashlib.sha256(raw).hexdigest() != digest:
                    raise ValueError("manifest digest mismatch")
                manifest = json.loads(raw)
                media_type = descriptor.get("mediaType", "")
                if media_type not in ("application/vnd.oci.image.manifest.v1+json",
                                      "application/vnd.docker.distribution.manifest.v2+json"):
                    raise ValueError("expected a single-platform image manifest")
                location = (path, manifest_member.offset_data, manifest_member.size, media_type, digest)
                self.manifests[repository, tag] = location
                self.manifests[repository, digest] = location
                for blob in [manifest["config"], *manifest.get("layers", [])]:
                    blob_digest = blob.get("digest", "")
                    if not DIGEST.fullmatch(blob_digest):
                        raise ValueError("invalid blob digest")
                    member = members.get("blobs/" + blob_digest.replace(":", "/", 1))
                    if member is None or member.size != blob["size"]:
                        raise ValueError("missing or incorrectly sized blob " + blob_digest)
                    self.blobs[repository, blob_digest] = (path, member.offset_data, member.size,
                                                           "application/octet-stream", blob_digest)


def handler_for(registry):
    class Handler(BaseHTTPRequestHandler):
        def do_HEAD(self):
            self.serve(False)

        def do_GET(self):
            self.serve(True)

        def serve(self, send_body):
            path = unquote(urlsplit(self.path).path)
            if path in ("/v2", "/v2/"):
                self.send_response(200)
                self.send_header("Docker-Distribution-Api-Version", "registry/2.0")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            match = re.fullmatch(r"/v2/(.+)/(manifests|blobs)/([^/]+)", path)
            if match is None:
                self.send_error(404)
                return
            repository, kind, reference = match.groups()
            location = (registry.manifests if kind == "manifests" else registry.blobs).get((repository, reference))
            if location is None:
                self.send_error(404)
                return
            file, offset, size, media_type, digest = location
            start, end = 0, size - 1
            range_header = self.headers.get("Range")
            if range_header:
                match = re.fullmatch(r"bytes=(\d+)-(\d*)", range_header)
                if match is None or int(match[1]) >= size:
                    self.send_error(416)
                    return
                start = int(match[1])
                end = min(int(match[2]) if match[2] else end, end)
                if end < start:
                    self.send_error(416)
                    return
            self.send_response(206 if range_header else 200)
            self.send_header("Docker-Distribution-Api-Version", "registry/2.0")
            self.send_header("Docker-Content-Digest", digest)
            self.send_header("Content-Type", media_type)
            self.send_header("Content-Length", str(end - start + 1))
            self.send_header("Accept-Ranges", "bytes")
            if range_header:
                self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
            self.end_headers()
            if send_body:
                try:
                    with file.open("rb") as stream:
                        stream.seek(offset + start)
                        remaining = end - start + 1
                        while remaining:
                            chunk = stream.read(min(remaining, 1024 * 1024))
                            if not chunk:
                                break
                            self.wfile.write(chunk)
                            remaining -= len(chunk)
                except (BrokenPipeError, ConnectionResetError):
                    pass

        def log_message(self, _format, *_args):
            pass

    return Handler


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bind", required=True)
    parser.add_argument("--port", required=True, type=int)
    parser.add_argument("archives", nargs="+", type=Path)
    args = parser.parse_args()
    registry = ArchiveRegistry(args.archives)
    with ThreadingHTTPServer((args.bind, args.port), handler_for(registry)) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
