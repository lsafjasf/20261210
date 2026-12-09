import json
import threading
import unittest
import urllib.error
import urllib.request
import urllib.parse

from arbitration import ConflictArbitrationEngine
from arbitration.http_server import serve


class HttpArbitrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine = ConflictArbitrationEngine()
        cls.server, cls.port = serve(cls.engine)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def _request(self, method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=data,
            method=method,
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read())

    def test_http_write_confirm_query_and_sealed_error(self):
        status, admission = self._request("POST", "/writes", {
            "business_key": "bk-http",
            "write_id": "w-http-a",
            "cluster": "write-cluster-a",
            "payload": {"v": 1},
            "event_time_ms": 1000,
        })
        self.assertEqual(status, 200)
        self.assertTrue(admission["ok"])
        case_id = admission["case_id"]

        status, dup = self._request("POST", "/writes", {
            "business_key": "bk-http",
            "write_id": "w-http-a",
            "cluster": "write-cluster-a",
            "payload": {"v": 1},
            "event_time_ms": 1000,
        })
        self.assertEqual(status, 200)
        self.assertTrue(dup["duplicate"])

        status, other = self._request("POST", "/writes", {
            "business_key": "bk-http",
            "write_id": "w-http-b",
            "cluster": "write-cluster-b",
            "payload": {"v": 2},
            "event_time_ms": 2000,
        })
        self.assertEqual(status, 200)

        status, confirmed = self._request("POST", "/confirm", {"case_id": case_id})
        self.assertEqual(status, 200)
        self.assertEqual(confirmed["decision"]["winner_write_id"], "w-http-b")
        self.assertTrue(confirmed["decision"]["explanation"])

        status, queried = self._request("GET", f"/cases/{urllib.parse.quote(case_id, safe='')}")
        self.assertEqual(status, 200)
        self.assertTrue(queried["confirmed"])
        self.assertEqual(queried["decision"]["decision_hash"], confirmed["decision"]["decision_hash"])

        status, sealed = self._request("POST", "/writes", {
            "business_key": "bk-http",
            "write_id": "w-http-late",
            "cluster": "write-cluster-b",
            "payload": {"v": 3},
        })
        self.assertEqual(status, 409)
        self.assertEqual(sealed["type"], "CaseSealedError")

        status, reuse = self._request("POST", "/writes", {
            "business_key": "bk-http",
            "write_id": "w-http-a",
            "cluster": "write-cluster-a",
            "payload": {"v": 999},
        })
        self.assertEqual(status, 409)
        self.assertEqual(reuse["type"], "DuplicateWriteIdError")

        status, missing = self._request("GET", "/cases/no-such-case")
        self.assertEqual(status, 404)

        status, stats = self._request("GET", "/stats")
        self.assertEqual(status, 200)
        self.assertGreaterEqual(stats["confirmed_cases"], 1)


if __name__ == "__main__":
    unittest.main()
