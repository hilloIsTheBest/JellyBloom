import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import configure


class ConfigurationTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        source = Path(__file__).parent
        for name in (".env.example", "vpn.env.example"):
            (self.root / name).write_text((source / name).read_text())
        self.values = configure.read_env(self.root / ".env.example")
        self.values.update({key: "https://server.example.test" for key in configure.URLS})
        self.values.update({key: "not-a-real-credential-" + "x" * 32 for key in configure.KEYS})
        self.values["JELLYFIN_USER_ID"] = "00000000-0000-0000-0000-000000000001"
        self.values.update(PUID=str(os.getuid()), PGID=str(os.getgid()))

    def test_setup_round_trips_literal_secrets_protects_files_and_refuses_overwrite(self):
        self.values["SEERR_API_KEY"] = "literal$secret'not-expanded"
        configure.save(self.root, self.values)
        self.assertEqual(configure.read_env(self.root / ".env"), self.values)
        for name in (".env", "vpn.env"):
            self.assertEqual((self.root / name).stat().st_mode & 0o777, 0o600)
        self.assertTrue((self.root / "library" / "TV").is_dir())
        with self.assertRaisesRegex(ValueError, "already exists"):
            configure.save(self.root, self.values)

    def test_invalid_credentials_or_paths_do_not_create_configuration(self):
        for key, value in (("STREAM_URL", "http://localhost:8090"),
                           ("SEERR_URL", "https://name:secret@server.example.test"),
                           ("LIBRARY_DIR", "/"), ("SECRET_TOKEN", "short"),
                           ("SEERR_API_KEY", "bad\nline")):
            with self.subTest(key=key), self.assertRaises(ValueError):
                configure.save(self.root, {**self.values, key: value})
            self.assertFalse((self.root / ".env").exists())

    def test_setup_preserves_existing_vpn_credentials_and_offline_check_is_read_only(self):
        vpn = self.root / "vpn.env"
        vpn.write_text("existing-vpn-configuration\n")
        vpn.chmod(0o600)
        configure.save(self.root, self.values)
        before = (self.root / ".env").read_bytes()
        with patch.object(configure.shutil, "which", return_value="docker"), \
                patch.object(configure.subprocess, "run") as run:
            run.return_value.returncode = 0
            self.assertEqual(configure.check(self.root, self.values), [])
            self.assertEqual(run.call_args.args[0], ["docker", "compose", "config", "--quiet"])
        self.assertEqual(vpn.read_text(), "existing-vpn-configuration\n")
        self.assertEqual((self.root / ".env").read_bytes(), before)

    def test_speed_tuning_rejects_invalid_values_without_writing_credentials(self):
        for key, value in (("STRICT_SPEED_EVIDENCE_TTL_SECONDS", "0"),
                           ("STRM_HEALTH_SPEED_PROBE_BYTES", "not-a-number"),
                           ("STRM_HEALTH_SPEED_PROBE_BYTES", "1"),
                           ("STRM_HEALTH_SPEED_PROBES_PER_TICK", "-1"),
                           ("STRM_HEALTH_SLOW_CONFIRM_SECONDS", "1"),
                           ("STRM_HEALTH_SPEED_FACTOR", "nan"),
                           ("STRM_HEALTH_SPEED_FACTOR", "inf"),
                           ("STRM_HEALTH_SPEED_FACTOR", "0.5"),
                           ("STRM_HEALTH_SPEED_MIN_SECONDS", "0")):
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                configure.save(self.root, {**self.values, key: value})
            self.assertFalse((self.root / ".env").exists())

    def test_older_configuration_and_disabled_speed_checks_remain_valid(self):
        old = {key: value for key, value in self.values.items()
               if not key.startswith(("STRICT_SPEED_", "STRM_HEALTH_"))}
        self.assertEqual(configure.validate(old, self.root), [])
        configure.save(self.root, {**self.values, "STRM_HEALTH_SPEED_PROBES_PER_TICK": "0"})
        self.assertEqual(configure.read_env(self.root / ".env")["STRM_HEALTH_SPEED_PROBES_PER_TICK"], "0")


if __name__ == "__main__":
    unittest.main()
