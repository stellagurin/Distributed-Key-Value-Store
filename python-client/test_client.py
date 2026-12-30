import concurrent.futures
import unittest
from client import KVClient

class DistributedKVTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.kv = KVClient()

    def test_put_get_delete(self):
        self.kv.put("greeting", "hello")
        self.assertEqual(self.kv.get("greeting"), "hello")
        self.kv.delete("greeting")
        self.assertIsNone(self.kv.get("greeting"))

    def test_concurrent_writes(self):
        def write(i):
            self.kv.put(f"key-{i}", f"value-{i}")
            return self.kv.get(f"key-{i}")
        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
            results = list(pool.map(write, range(100)))
        self.assertEqual(results, [f"value-{i}" for i in range(100)])

if __name__ == "__main__":
    unittest.main()
