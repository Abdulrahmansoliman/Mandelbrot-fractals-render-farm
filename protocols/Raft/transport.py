import asyncio

import requests


class RaftTransport:
    def __init__(self, nodes, request_timeout=1):
        self.nodes = dict(nodes)
        self.request_timeout = request_timeout

    def send(self, node_id, message):
        url = self.nodes[node_id].rstrip("/")
        try:
            with requests.Session() as client:
                client.trust_env = False
                response = client.post(
                    f"{url}/raft/messages",
                    json=message.model_dump(mode="json"),
                    timeout=self.request_timeout,
                )
                response.raise_for_status()
            return True
        except requests.RequestException:
            print(f"{message.node_id}: could not send {message.message_type.value} to {node_id}", flush=True)
            return False

    async def broadcast(self, message):
        results = await asyncio.gather(*(
            asyncio.to_thread(self.send, node_id, message) for node_id in self.nodes
        ))
        return dict(zip(self.nodes, results))
