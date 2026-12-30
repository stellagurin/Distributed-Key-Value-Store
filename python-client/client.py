import os
import requests


class KVClient:
    def __init__(self, nodes=None, timeout=5):
        default_nodes = (
            "http://localhost:8084,"
            "http://localhost:8085,"
            "http://localhost:8086"
        )

        self.nodes = nodes or os.getenv("KV_NODES", default_nodes).split(",")
        self.nodes = [n.strip().rstrip("/") for n in self.nodes]

        self.timeout = timeout
        self.index = 0

    def _base(self):
        # Simple client-side failover.
        for offset in range(len(self.nodes)):
            node = self.nodes[(self.index + offset) % len(self.nodes)]

            try:
                response = requests.get(
                    node + "/health",
                    timeout=self.timeout
                )

                if response.ok:
                    self.index = (self.index + offset) % len(self.nodes)
                    return node

            except requests.RequestException:
                continue

        raise ConnectionError("No KV nodes are reachable")

    def put(self, key, value):
        response = requests.put(
            f"{self._base()}/kv/{key}",
            json={"value": value},
            timeout=self.timeout
        )
        response.raise_for_status()
        return response.json()

    def get(self, key):
        response = requests.get(
            f"{self._base()}/kv/{key}",
            timeout=self.timeout
        )

        if response.status_code == 404:
            return None

        response.raise_for_status()

        data = response.json()

        # Return only the stored value instead of the full record.
        if isinstance(data, dict):
            return data.get("value")

        return data

    def delete(self, key):
        response = requests.delete(
            f"{self._base()}/kv/{key}",
            timeout=self.timeout
        )
        response.raise_for_status()
        return response.json()
