import json
import pathlib
import subprocess
import tempfile
import unittest
from unittest import mock

import provision

SERVER = {"id": "srv-1", "state": "running", "public_ips": [{"address": "203.0.113.9"}]}


def peers(online: bool) -> subprocess.CompletedProcess:
    peer = {"HostName": "qwen4-35b-gpu", "Online": online, "TailscaleIPs": ["100.64.0.7"]}
    return subprocess.CompletedProcess([], 0, json.dumps({"Peer": {"k": peer}}), "")


class WriteResources(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = pathlib.Path(tmp.name) / "qwen4-resources.json"
        patches = [
            mock.patch.object(provision, "RESOURCES", self.path),
            mock.patch.object(provision.time, "sleep", lambda _s: None),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def read(self):
        return json.loads(self.path.read_text())

    def test_discovery_records_tailnet_ip_apart_from_public_ip(self):
        with mock.patch.object(provision.subprocess, "run", return_value=peers(True)):
            provision.write_resources(SERVER, "sg-1", start=True)
        data = self.read()
        self.assertEqual(data["tailnet_ip"], "100.64.0.7")
        self.assertEqual(data["public_ip"], "203.0.113.9")

    def test_discovery_timeout_fails_and_keeps_the_verified_target(self):
        self.path.write_text(json.dumps({"tailnet_ip": "100.1.1.1", "public_ip": "198.51.100.1"}))
        before = self.path.read_text()
        with mock.patch.object(provision.subprocess, "run", return_value=peers(False)), \
                mock.patch.object(provision.time, "time", side_effect=[0, 1, 1000]):
            with self.assertRaises(SystemExit) as ctx:
                provision.write_resources(SERVER, "sg-1", start=True)
        self.assertNotEqual(ctx.exception.code, 0)
        self.assertEqual(self.path.read_text(), before)

    def test_no_start_preserves_the_tailnet_ip(self):
        self.path.write_text(json.dumps({"tailnet_ip": "100.1.1.1"}))
        with mock.patch.object(provision.subprocess, "run") as run:
            provision.write_resources(SERVER, "sg-1", start=False)
        run.assert_not_called()
        data = self.read()
        self.assertEqual(data["tailnet_ip"], "100.1.1.1")
        self.assertEqual(data["public_ip"], "203.0.113.9")

    def test_no_start_on_first_run_leaves_no_tailnet_target(self):
        provision.write_resources(SERVER, "sg-1", start=False)
        self.assertIsNone(self.read()["tailnet_ip"])


if __name__ == "__main__":
    unittest.main()
