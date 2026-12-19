import importlib.util
import io
import tarfile
import tempfile
import unittest
from pathlib import Path


spec = importlib.util.spec_from_file_location(
    "prepare_rootless_image", Path(__file__).resolve().parents[1] / "prepare-rootless-image.py"
)
prepare = importlib.util.module_from_spec(spec)
spec.loader.exec_module(prepare)


def layer(entries):
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w") as archive:
        for name, kind, value in entries:
            member = tarfile.TarInfo(name)
            member.uid = 123
            member.gid = 456
            member.type = kind
            if kind in (tarfile.LNKTYPE, tarfile.SYMTYPE):
                member.linkname = value
            if kind == tarfile.REGTYPE:
                member.size = len(value)
            archive.addfile(member, io.BytesIO(value) if kind == tarfile.REGTYPE else None)
    return stream.getvalue()


class RootlessImageTest(unittest.TestCase):
    def test_flatten_respects_whiteouts_links_and_ownership(self):
        layers = {
            "base": layer([
                ("dir", tarfile.DIRTYPE, None),
                ("dir/old", tarfile.REGTYPE, b"old"),
                ("removed", tarfile.REGTYPE, b"removed"),
                ("binary", tarfile.REGTYPE, b"executable"),
                ("alias", tarfile.LNKTYPE, "binary"),
                ("symlink", tarfile.SYMTYPE, "/binary"),
            ]),
            "upper": layer([
                ("dir/new", tarfile.REGTYPE, b"new"),
                ("dir/.wh..wh..opq", tarfile.REGTYPE, b""),
                (".wh.removed", tarfile.REGTYPE, b""),
            ]),
        }
        with tempfile.TemporaryDirectory() as temporary:
            result = prepare.flatten_layers(
                {"layers": [{"digest": name} for name in layers]},
                lambda digest: io.BytesIO(layers[digest]), Path(temporary)
            )
            with tarfile.open(result) as archive:
                names = set(archive.getnames())
                self.assertNotIn("dir/old", names)
                self.assertNotIn("removed", names)
                self.assertIn("dir/new", names)
                self.assertTrue(archive.getmember("alias").islnk())
                self.assertTrue(archive.getmember("symlink").issym())
                self.assertEqual(archive.extractfile("alias").read(), b"executable")
                self.assertTrue(all(member.uid == member.gid == 0 for member in archive))

    def test_rejects_paths_outside_the_image(self):
        data = layer([("../outside", tarfile.REGTYPE, b"bad")])
        with tempfile.TemporaryDirectory() as temporary, self.assertRaises(ValueError):
            prepare.flatten_layers({"layers": [{"digest": "bad"}]}, lambda _: io.BytesIO(data), Path(temporary))


if __name__ == "__main__":
    unittest.main()
