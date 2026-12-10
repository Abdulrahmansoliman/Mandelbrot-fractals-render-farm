import json
import math
import time
from pathlib import Path
from threading import RLock


class FaultController:
    def __init__(self, path, nodes, workers=()):
        self.path = Path(path)
        self.nodes = sorted(nodes)
        self.workers = sorted(workers)
        self.lock = RLock()

    def initialize(self):
        return self._write([], 0, [])

    def _link(self, first, second):
        source, target = sorted((first, second))
        return {"source": source, "target": target}

    def _all_links(self):
        return [self._link(source, target)
                for index, source in enumerate(self.nodes)
                for target in self.nodes[index + 1:]]

    def _read(self):
        state = json.loads(self.path.read_text(encoding="utf-8"))
        if (
            not isinstance(state, dict)
            or type(state.get("revision")) is not int
            or state["revision"] < 0
        ):
            raise ValueError("Invalid network rules")
        if "blocked_links" not in state:
            isolated = state.get("isolated_nodes")
            if not isinstance(isolated, list) or any(node not in self.nodes for node in isolated):
                raise ValueError("Invalid network rules")
            state["blocked_links"] = [link for link in self._all_links()
                                      if link["source"] in isolated or link["target"] in isolated]
        links = state["blocked_links"]
        workers = state.setdefault("workers", [])
        if not isinstance(workers, list) or any(not isinstance(worker, str) or not worker or worker in self.nodes for worker in workers):
            raise ValueError("Invalid worker IDs in network rules")
        participants = self.nodes + workers
        if not isinstance(links, list) or any(
            not isinstance(link, dict)
            or link.get("source") not in participants
            or link.get("target") not in participants
            or link["source"] >= link["target"]
            for link in links
        ):
            raise ValueError("Invalid network rules")
        rules = state.setdefault("link_faults", [])
        if not isinstance(rules, list):
            raise ValueError("Invalid link faults")
        for rule in rules:
            if (not isinstance(rule, dict) or rule.get("source") not in participants
                    or rule.get("target") not in participants or rule["source"] >= rule["target"]):
                raise ValueError("Invalid link fault")
            self._validate_faults(rule.get("delay_ms"), rule.get("request_loss_percent"), rule.get("response_loss_percent"))
        return state

    def _write(self, links, revision, faults, workers=None):
        state = {"revision": revision, "workers": self.workers if workers is None else workers,
                 "blocked_links": sorted(links, key=lambda link: (link["source"], link["target"])),
                 "link_faults": sorted(faults, key=lambda rule: (rule["source"], rule["target"]))}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(".tmp")
        temporary.write_text(json.dumps(state), encoding="utf-8")
        for attempt in range(50):
            try:
                temporary.replace(self.path)
                break
            except PermissionError:
                if attempt == 49:
                    raise
                time.sleep(0.01)
        return self.get_status()

    def get_status(self):
        state = self._read()
        state["nodes"] = self.nodes.copy()
        state["isolated_nodes"] = [
            node for node in self.nodes if len(self.nodes) > 1 and all(
                self._link(node, other) in state["blocked_links"] for other in self.nodes if other != node
            )
        ]
        state["total_partition"] = bool(self._all_links()) and all(
            link in state["blocked_links"] for link in self._all_links()
        )
        state["active"] = bool(state["blocked_links"] or state["link_faults"])
        return state

    def _block_links(self, links):
        with self.lock:
            state = self._read()
            new_links = [link for link in links if link not in state["blocked_links"]]
            if not new_links:
                return self.get_status()
            return self._write(state["blocked_links"] + new_links, state["revision"] + 1, state["link_faults"], state["workers"])

    def isolate(self, node_id):
        if node_id not in self.nodes:
            raise ValueError("Unknown coordinator")
        return self._block_links([self._link(node_id, other) for other in self.nodes if other != node_id])

    def block_link(self, source, target):
        if source not in self.nodes or target not in self.nodes:
            raise ValueError("Unknown coordinator")
        if source == target:
            raise ValueError("Choose two different coordinators")
        return self._block_links([self._link(source, target)])

    def partition_all(self):
        return self._block_links(self._all_links())

    def restore(self):
        with self.lock:
            state = self._read()
            return self._write([], state["revision"] + 1, [], state["workers"])

    def _validate_faults(self, delay_ms, request_loss_percent, response_loss_percent):
        if type(delay_ms) is not int or not 0 <= delay_ms <= 10000:
            raise ValueError("Delay must be a whole number between 0 and 10000 milliseconds")
        for rate in (request_loss_percent, response_loss_percent):
            if type(rate) not in (int, float) or not math.isfinite(rate) or not 0 <= rate <= 100:
                raise ValueError("Loss percentages must be between 0 and 100")

    def configure(self, source, target, delay_ms=0, request_loss_percent=0, response_loss_percent=0, blocked=False):
        self._validate_faults(delay_ms, request_loss_percent, response_loss_percent)
        if type(blocked) is not bool:
            raise ValueError("Blocked must be true or false")
        with self.lock:
            state = self._read()
            if source not in self.nodes + state["workers"] or (target != "all" and target not in self.nodes):
                raise ValueError("Choose a known node or worker and a coordinator")
            if source == target:
                raise ValueError("Choose two different endpoints")
            targets = [node for node in self.nodes if node != source] if target == "all" else [target]
            links = [self._link(source, node) for node in targets]
            remaining_blocks = [link for link in state["blocked_links"] if link not in links]
            faults = [rule for rule in state["link_faults"] if self._link(rule["source"], rule["target"]) not in links]
            if blocked:
                remaining_blocks.extend(links)
            if delay_ms or request_loss_percent or response_loss_percent:
                faults.extend({**link, "delay_ms": delay_ms, "request_loss_percent": request_loss_percent,
                               "response_loss_percent": response_loss_percent} for link in links)
            return self._write(remaining_blocks, state["revision"] + 1, faults, state["workers"])

    def link_policy(self, sender, receiver):
        if sender == receiver:
            return {"revision": 0, "blocked": False}
        state = self._read()
        link = self._link(sender, receiver)
        rule = next((rule for rule in state["link_faults"] if self._link(rule["source"], rule["target"]) == link), {})
        return {**rule, "revision": state["revision"], "blocked": link in state["blocked_links"]}

    def blocked_revision(self, sender, receiver):
        if sender == receiver or not sender or not receiver:
            return None
        state = self._read()
        if self._link(sender, receiver) in state["blocked_links"]:
            return state["revision"]
        return None
