#!/usr/bin/env python3
"""Prepare an OCI test archive for a single-ID rootless user namespace."""

import argparse
import gzip
import hashlib
import json
import shutil
import tarfile
import tempfile
from pathlib import Path, PurePosixPath


def digest_file(path):
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


def write_json(path, value):
    path.write_bytes(json.dumps(value, separators=(",", ":")).encode())


def archive_name(name):
    path = PurePosixPath(name)
    if path.is_absolute() or ".." in path.parts:
        raise ValueError("invalid archive path " + name)
    return str(path)


def root_ownership(member):
    member.uid = member.gid = 0
    member.uname = member.gname = "root"
    for key in ("uid", "gid", "uname", "gname", "SCHILY.uid", "SCHILY.gid"):
        member.pax_headers.pop(key, None)


def flatten_layers(manifest, read_blob, directory):
    entries = {}

    def remove_tree(name):
        for existing in list(entries):
            if existing == name or existing.startswith(name + "/"):
                del entries[existing]

    for number, layer in enumerate(manifest["layers"]):
        changes = []
        whiteouts = []
        with read_blob(layer["digest"]) as stream, tarfile.open(fileobj=stream, mode="r|*") as archive:
            for index, member in enumerate(archive):
                name = archive_name(member.name)
                path = PurePosixPath(name)
                if path.name == ".wh..wh..opq":
                    whiteouts.append((str(path.parent), True))
                    continue
                if path.name.startswith(".wh."):
                    whiteouts.append((str(path.parent / path.name[4:]), False))
                    continue
                member.name = name
                root_ownership(member)
                content = None
                if member.isfile():
                    content = directory / f"entry-{number}-{index}"
                    with content.open("wb") as output, archive.extractfile(member) as source:
                        shutil.copyfileobj(source, output)
                changes.append((name, member, content))
        # Whiteouts remove lower-layer entries, regardless of their order in this layer.
        for name, opaque in whiteouts:
            if opaque:
                prefix = "" if name == "." else name + "/"
                for existing in list(entries):
                    if existing != name and existing.startswith(prefix):
                        del entries[existing]
            else:
                remove_tree(name)
        for name, member, content in changes:
            if member.islnk():
                target = archive_name(member.linkname)
                if target not in entries or entries[target][1] is None:
                    raise ValueError("unresolved hard link " + target)
                content = entries[target][1]
                member.linkname = entries[target][0].linkname if entries[target][0].islnk() else target
                member.size = 0
            if not member.isdir():
                remove_tree(name)
            entries[name] = (member, content)

    raw = directory / "flattened.tar"
    with tarfile.open(raw, "w", format=tarfile.PAX_FORMAT) as output:
        for name in sorted(entries, key=lambda item: (entries[item][0].islnk(), len(PurePosixPath(item).parts), item)):
            member, content = entries[name]
            if member.islnk():
                target = entries.get(member.linkname)
                if target is not None and target[1] == content and target[0].isfile():
                    output.addfile(member)
                    continue
                member.type = tarfile.REGTYPE
                member.linkname = ""
                member.size = content.stat().st_size
            if content is None:
                output.addfile(member)
            else:
                with content.open("rb") as stream:
                    output.addfile(member, stream)
    return raw


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--flatten", action="store_true", help="combine layers for native snapshotters")
    parser.add_argument("--run-as-root", action="store_true", help="use UID and GID zero for the image's default user")
    args = parser.parse_args()
    if args.destination.exists():
        parser.error("destination must be a new archive")
    with tempfile.TemporaryDirectory() as temporary, tarfile.open(args.source, "r:*") as source:
        directory = Path(temporary)
        files = {}

        def read_blob(digest):
            algorithm, value = digest.split(":", 1)
            if algorithm != "sha256" or len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
                raise ValueError("invalid blob digest")
            stream = source.extractfile("blobs/" + algorithm + "/" + value)
            if stream is None:
                raise ValueError("missing blob " + digest)
            return stream

        def register(path):
            digest = digest_file(path)
            files[digest] = path
            return {"digest": digest, "size": path.stat().st_size}

        index = json.load(source.extractfile("index.json"))
        if len(index["manifests"]) != 1:
            raise ValueError("expected a single-platform image")
        descriptor = index["manifests"][0]
        manifest = json.load(read_blob(descriptor["digest"]))
        config = json.load(read_blob(manifest["config"]["digest"]))
        if args.run_as_root:
            config.setdefault("config", {})["User"] = "0:0"
        diff_ids = []
        if args.flatten:
            raw = flatten_layers(manifest, read_blob, directory)
            diff_ids.append(digest_file(raw))
            compressed = directory / "flattened.gz"
            with raw.open("rb") as stream, compressed.open("wb") as output:
                with gzip.GzipFile(fileobj=output, mode="wb", compresslevel=1, mtime=0) as zipped:
                    shutil.copyfileobj(stream, zipped)
            layer = manifest["layers"][0].copy()
            layer.update(register(compressed))
            manifest["layers"] = [layer]
            if "history" in config:
                config["history"] = [{"created_by": "rootless smoke image"}]
            raw.unlink()
        for index_number, layer in enumerate([] if args.flatten else manifest["layers"]):
            raw = directory / ("layer-" + str(index_number) + ".tar")
            with read_blob(layer["digest"]) as stream, tarfile.open(fileobj=stream, mode="r|*") as original:
                with tarfile.open(raw, "w", format=tarfile.PAX_FORMAT) as rewritten:
                    for member in original:
                        root_ownership(member)
                        content = original.extractfile(member) if member.isfile() else None
                        rewritten.addfile(member, content)
            diff_ids.append(digest_file(raw))
            compressed = directory / ("layer-" + str(index_number) + ".gz")
            with raw.open("rb") as stream, compressed.open("wb") as output:
                with gzip.GzipFile(fileobj=output, mode="wb", compresslevel=1, mtime=0) as zipped:
                    shutil.copyfileobj(stream, zipped)
            layer.update(register(compressed))
            raw.unlink()
        config["rootfs"]["diff_ids"] = diff_ids
        config_path = directory / "config.json"
        write_json(config_path, config)
        manifest["config"].update(register(config_path))
        manifest_path = directory / "manifest.json"
        write_json(manifest_path, manifest)
        descriptor.update(register(manifest_path))
        (directory / "oci-layout").write_text('{"imageLayoutVersion":"1.0.0"}')
        write_json(directory / "index.json", index)
        with tarfile.open(args.destination, "x") as output:
            for name in ("oci-layout", "index.json"):
                output.add(directory / name, arcname=name)
            for digest, path in files.items():
                output.add(path, arcname="blobs/" + digest.replace(":", "/", 1))


if __name__ == "__main__":
    main()
