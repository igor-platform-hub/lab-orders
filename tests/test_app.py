import json
import os
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import app as orders_app


def http_json(url, method="GET", payload=None, data=None):
    body = data
    headers = {}
    if payload is not None:
        body = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


class OrdersTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        os.environ["DATA_DIR"] = self.tmp.name
        os.environ["PORT"] = "0"
        os.environ["CHAOS_ERROR_RATE"] = "0"
        os.environ["WRITE_FAIL_RATE"] = "0"
        os.environ["CHAOS_LATENCY_MS"] = "0"
        os.environ["ACCESS_LOG_FILE"] = os.path.join(self.tmp.name, "access.log")
        self.settings = orders_app.Settings()
        self.app = orders_app.App(self.settings)
        self.server = orders_app.create_server(self.app)
        self.port = self.server.server_address[1]
        self.base = f"http://127.0.0.1:{self.port}"
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        self.tmp.cleanup()

    def test_probes_and_metrics(self):
        self.assertEqual(http_json(self.base + "/healthz")[0], 200)
        self.assertEqual(http_json(self.base + "/readyz")[0], 200)
        self.assertEqual(http_json(self.base + "/startupz")[0], 200)
        with urllib.request.urlopen(self.base + "/metrics", timeout=5) as resp:
            metrics = resp.read().decode("utf-8")
        self.assertIn("orders_requests_total", metrics)
        self.assertIn("orders_ready 1", metrics)

    def test_create_read_patch_and_persistence(self):
        code, created = http_json(self.base + "/orders", "POST", {"item": "coffee", "quantity": 2, "customer": "ana"})
        self.assertEqual(code, 201)
        order_id = created["id"]
        self.assertEqual(created["status"], "pending")
        self.assertEqual(http_json(self.base + "/orders/" + order_id)[1]["item"], "coffee")

        code, patched = http_json(self.base + "/orders/" + order_id, "PATCH", {"status": "processing"})
        self.assertEqual(code, 200)
        self.assertEqual(patched["attempts"], 1)
        code, patched = http_json(self.base + "/orders/" + order_id, "PATCH", {"status": "done"})
        self.assertEqual(code, 200)
        code, _ = http_json(self.base + "/orders/" + order_id, "PATCH", {"status": "pending"})
        self.assertEqual(code, 409)

        restarted = orders_app.App(self.settings)
        self.assertEqual(restarted.store.get(order_id)["status"], "done")
        code, listing = http_json(self.base + "/orders?status=done")
        self.assertEqual(code, 200)
        self.assertEqual(listing["total"], 1)

    def test_validation_and_security(self):
        self.assertEqual(http_json(self.base + "/orders", "POST", {"item": "", "quantity": 1})[0], 400)
        self.assertEqual(http_json(self.base + "/orders", "POST", {"item": "x", "quantity": 0})[0], 400)
        self.assertEqual(http_json(self.base + "/orders", "POST", {"item": "x", "quantity": True})[0], 400)
        self.assertEqual(http_json(self.base + "/orders/../secret", "GET")[0], 404)
        self.assertEqual(http_json(self.base + "/orders/bad!id", "GET")[0], 400)
        self.assertEqual(http_json(self.base + "/orders", "POST", data=b"{" * 100)[0], 400)
        code, _ = http_json(self.base + "/orders", "POST", data=b"x" * 70000)
        self.assertEqual(code, 413)
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            urllib.request.urlopen(self.base + "/unknown", timeout=5)
        self.assertEqual(ctx.exception.code, 404)
        self.assertEqual(os.stat(self.app.store.data_file).st_mode & 0o777, 0o600)

    def test_unwritable_data_dir_breaks_readiness(self):
        blocker = os.path.join(self.tmp.name, "not-a-directory")
        with open(blocker, "w", encoding="utf-8") as fh:
            fh.write("x")
        self.app.store.data_dir = blocker
        self.assertIsNotNone(self.app.store.writability_error())
        self.assertEqual(http_json(self.base + "/readyz")[0], 503)

    def test_concurrent_creates_do_not_corrupt_state(self):
        def create(i):
            return http_json(self.base + "/orders", "POST", {"item": f"item-{i}", "quantity": 1})

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(create, range(24)))
        self.assertTrue(all(code == 201 for code, _ in results))
        ids = {body["id"] for _, body in results}
        self.assertEqual(len(ids), 24)
        persisted = orders_app.App(self.settings).store.orders
        self.assertEqual(len(persisted), 24)
        self.assertTrue(ids.issubset(set(persisted.keys())))


if __name__ == "__main__":
    unittest.main()
