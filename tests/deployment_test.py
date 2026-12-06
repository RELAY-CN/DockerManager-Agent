"""发布包与部署边界的无特权回归测试。"""
import hashlib
import importlib.util
import io
import os
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import subprocess

spec = importlib.util.spec_from_file_location("deploy", Path(__file__).parents[1] / "scripts" / "deploy.py")
deploy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deploy)

class DeploymentTest(unittest.TestCase):
    def test_activation_failure_restores_files_even_when_rollback_stop_fails(self):
        for upgrade in (False, True):
            with self.subTest(upgrade=upgrade), tempfile.TemporaryDirectory() as temp:
                root = Path(temp).resolve()
                old, release, current = root / "old", root / "new", root / "current"
                old.mkdir()
                release.mkdir()
                unit = root / (deploy.PROJECT + ".service")
                (release / unit.name).write_bytes(b"new unit")
                if upgrade:
                    current.symlink_to(old, target_is_directory=True)
                    unit.write_bytes(b"old unit")
                calls = []
                def command(*args):
                    calls.append(args)
                    if args[1] == "start" and current.is_symlink() and current.resolve() == release:
                        raise subprocess.CalledProcessError(1, args)
                    if args[1] == "stop" and current.is_symlink() and current.resolve() == release:
                        raise subprocess.CalledProcessError(2, args)
                with patch.object(deploy, "run", side_effect=command), patch.object(deploy.time, "sleep"):
                    with self.assertRaisesRegex(RuntimeError, "回滚异常"):
                        deploy.activate(current, release, unit)
                if upgrade:
                    self.assertEqual(old, current.resolve())
                    self.assertEqual(b"old unit", unit.read_bytes())
                    self.assertEqual(("systemctl", "start", deploy.PROJECT), calls[-1])
                else:
                    self.assertFalse(current.is_symlink())
                    self.assertFalse(unit.exists())
                    self.assertIn(("systemctl", "disable", deploy.PROJECT), calls)

    def test_download_prefix_and_origin(self):
        for base, expected in [("api.a.com", "https://api.a.com"), ("api.a.com/a/", "https://api.a.com/a")]:
            self.assertEqual(expected + "/" + deploy.PROJECT + "_v1_linux_amd64.tar.gz", deploy.archive_url(base, "v1", "amd64"))
        for address in ["https://api.a.com/a", "https://api.a.com?", "https://api.a.com#", "https://:443", "https://user@api.a.com", "http://api.a.com"]:
            with self.assertRaises(ValueError):
                deploy.normalize_url(address, origin=True)
        self.assertEqual("https://api.a.com", deploy.normalize_url("api.a.com/", origin=True))

    def test_configuration_is_preserved(self):
        with tempfile.TemporaryDirectory() as temp:
            target = Path(temp) / "config.env"
            token = Path(temp) / "token"
            token.write_text("x" * 40)
            self.assertTrue(deploy.ensure_config(target, "https://manager.example", token))
            before = target.read_bytes()
            if os.name != "nt":
                self.assertFalse(deploy.ensure_config(target, "https://changed.example", token))
                self.assertEqual(before, target.read_bytes())
                self.assertEqual(0o600, target.stat().st_mode & 0o777)

    def test_unsafe_archives_and_unlisted_files_are_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            for name, kind in [("../escape", tarfile.REGTYPE), ("/escape", tarfile.REGTYPE), ("link", tarfile.SYMTYPE)]:
                archive = Path(temp) / "bad.tar.gz"
                with tarfile.open(archive, "w:gz") as package:
                    info = tarfile.TarInfo(name)
                    info.type = kind
                    info.linkname = "../escape"
                    package.addfile(info, io.BytesIO(b""))
                with self.assertRaises(ValueError):
                    deploy.unpack(archive, Path(temp) / "extract")

    def test_complete_archive_and_checksum(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            files = {deploy.PROJECT: b"binary", "VERSION": b"v1", "deploy.py": b"script",
                     deploy.PROJECT + ".service": b"unit", "config.env.example": b"env", "README.md": b"readme"}
            if deploy.IS_MANAGER:
                files["web/index.html"] = b"html"
            files["MANIFEST.sha256"] = "".join(hashlib.sha256(data).hexdigest() + "  " + name + "\n" for name, data in files.items()).encode()
            archive = root / "release.tar.gz"
            with tarfile.open(archive, "w:gz") as package:
                for name, data in files.items():
                    info = tarfile.TarInfo("./" + name)
                    info.size = len(data)
                    package.addfile(info, io.BytesIO(data))
            destination = root / "release"
            deploy.unpack(archive, destination)
            self.assertEqual(b"html" if deploy.IS_MANAGER else b"binary", (destination / ("web/index.html" if deploy.IS_MANAGER else deploy.PROJECT)).read_bytes())

if __name__ == "__main__":
    unittest.main()
