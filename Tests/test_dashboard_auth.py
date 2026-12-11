import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import requests

from cluster.manager import ClusterManager
from dashboard.auth import read_credentials
from Tests.test_simulation import dashboard


class DashboardAuthTests(unittest.TestCase):
    def test_missing_credentials(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertIsNone(read_credentials())
            with self.assertRaises(ValueError):
                read_credentials(required=True)

    def test_partial_or_invalid_credentials(self):
        for settings in (
            {"FARM_AUTH_USERNAME": "demo"},
            {"FARM_AUTH_PASSWORD": "test-password"},
            {"FARM_AUTH_USERNAME": "a:b", "FARM_AUTH_PASSWORD": "test-password"},
        ):
            with self.subTest(settings=list(settings)), patch.dict(os.environ, settings, clear=True):
                with self.assertRaises(ValueError):
                    read_credentials()

    def test_launcher_requires_login_before_creating_manager(self):
        from main import main

        with patch.dict(os.environ, {}, clear=True), patch("main.create_manager") as manager:
            with self.assertRaises(SystemExit):
                main()
            manager.assert_not_called()

    def test_real_dashboard_routes_and_controls(self):
        settings = {"FARM_AUTH_USERNAME": "demo", "FARM_AUTH_PASSWORD": "test-password"}
        with TemporaryDirectory() as temporary, patch.dict(os.environ, settings), requests.Session() as client:
            client.trust_env = False
            manager = ClusterManager({"node_1": "http://127.0.0.1:1"}, Path(temporary) / "raft")
            with dashboard(manager) as (url, simulation), patch.object(manager, "kill_node", return_value=True) as kill:
                for path in ("/", "/dashboard/static/app.js", "/docs", "/openapi.json", "/events", "/dashboard/image", "/dashboard/state"):
                    response = client.get(url + path, timeout=5)
                    self.assertEqual(response.status_code, 401, path)
                    self.assertIn("Basic", response.headers["WWW-Authenticate"])
                for authorization in ("Basic !!!", "Basic ZGVtbw==", "Bearer bad"):
                    response = client.post(url + "/nodes/node_1/kill", headers={"Authorization": authorization}, timeout=5)
                    self.assertEqual(response.status_code, 401)
                for credentials in (("demo", "wrong"), ("wrong", "test-password")):
                    response = client.post(url + "/nodes/node_1/kill", auth=credentials, timeout=5)
                    self.assertEqual(response.status_code, 401)
                kill.assert_not_called()
                client.auth = ("demo", "test-password")
                for path in ("/", "/dashboard/static/app.js", "/docs", "/openapi.json", "/simulation"):
                    self.assertEqual(client.get(url + path, timeout=5).status_code, 200, path)
                for headers in ({"Origin": "https://unrelated.example"}, {"Origin": "null"}, {"Sec-Fetch-Site": "cross-site"}):
                    self.assertEqual(client.post(url + "/nodes/node_1/kill", headers=headers, timeout=5).status_code, 403)
                kill.assert_not_called()
                response = client.post(url + "/nodes/node_1/kill", headers={"Origin": url}, timeout=5)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.headers["Cache-Control"], "no-store")
                kill.assert_called_once_with("node_1")
                simulation.phase = "paused"
                client.auth = None
                self.assertEqual(client.post(url + "/nodes/node_1/kill", timeout=5).status_code, 401)
                simulation.phase = "stopped"


if __name__ == "__main__":
    unittest.main()
