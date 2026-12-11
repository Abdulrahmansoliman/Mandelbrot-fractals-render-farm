from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import time

import requests
from fastapi import HTTPException


class DashboardGateway:
    def __init__(self, manager):
        self.manager = manager

    def _request(self, node_id, method, path, timeout=1, **kwargs):
        if getattr(self.manager, "paused", False):
            raise HTTPException(409, "Resume the simulation to request live coordinator data")
        if node_id not in self.manager.nodes:
            raise HTTPException(404, "Unknown coordinator")
        url = self.manager.nodes[node_id].rstrip("/")
        with requests.Session() as client:
            client.trust_env = False
            return client.request(method, url + path, timeout=(0.5, timeout), **kwargs)

    def _observe_node(self, item):
        node_id, process = item
        result = {"node_id": node_id, **process, "reachable": False, "state": None}
        if process["alive"] is False:
            result["error"] = "Process has not started yet" if process.get("startup_state") == "not_started" else "Process stopped"
            return result
        try:
            response = self._request(node_id, "GET", "/dashboard/snapshot", timeout=2)
            response.raise_for_status()
            result.update(alive=True, reachable=True, state=response.json())
        except requests.Timeout:
            result["error"] = "No status reply within 2 seconds. The process is alive; retrying automatically."
        except requests.ConnectionError:
            result["error"] = "Could not connect to the HTTP server. The process is alive; retrying automatically."
        except requests.HTTPError as error:
            result["error"] = f"The status endpoint returned HTTP {error.response.status_code}. The process is alive."
        except (requests.RequestException, ValueError):
            result["error"] = "Could not read the node's status response. The process is alive; retrying automatically."
        if not result["reachable"] and process.get("process_status_error"):
            result["error"] = "Container status unavailable; HTTP probe also failed. Retrying automatically."
        return result

    def get_state(self):
        sample_started = time.monotonic()
        cluster = self.manager.get_status()
        with ThreadPoolExecutor(max_workers=len(cluster["nodes"]) or 1) as pool:
            nodes = list(pool.map(self._observe_node, cluster["nodes"].items()))
        observed = [node for node in nodes if node["reachable"]]
        leaders = [node for node in observed if node["state"]["role"] in ("Leader", "Single coordinator")]
        leader = max(leaders, key=lambda node: node["state"]["term"] or 0, default=None)
        with_job = [node for node in observed if node["state"]["job"] is not None]
        source = max(with_job, key=lambda node: (node["state"]["applied_length"] or 0,
                                               node["state"]["role"] == "Leader"), default=None)
        network = self.manager.network.get_status()
        recovery = self.manager.recovery.observe(nodes, network, sample_started) if cluster["mode"] == "raft" else None
        return {
            "run_id": cluster["run_id"], "mode": cluster["mode"],
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "nodes": nodes, "workers": cluster["workers"],
            "network": network, "recovery": recovery,
            "leader_id": leader["node_id"] if leader else None,
            "preview_source": source["node_id"] if source else None,
            "preview": source["state"] if source else None,
        }

    def leader_request(self, method, path, **kwargs):
        state = self.get_state()
        if state["mode"] != "raft" and path in ("/jobs", "/jobs/image"):
            raise HTTPException(409, "Job submission and final download currently use Raft mode")
        if state["leader_id"] is None:
            raise HTTPException(503, "No leader is currently reachable. Wait for an election and retry.")
        return self.proxy(state["leader_id"], method, path, timeout=15, **kwargs)

    def proxy(self, node_id, method, path, **kwargs):
        try:
            response = self._request(node_id, method, path, **kwargs)
        except requests.RequestException as error:
            raise HTTPException(503, "No reply from the coordinator. The operation may have succeeded; check the current job before retrying.") from error
        if not response.ok:
            try:
                detail = response.json().get("detail", response.text)
            except ValueError:
                detail = "The coordinator could not complete this request"
            raise HTTPException(response.status_code, detail)
        return response
