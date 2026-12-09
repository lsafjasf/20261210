import threading
import time
import unittest

from eco_mode.governor import Governor
from eco_mode.server import EcoServer, send_request


class ConcurrentLoadTest(unittest.TestCase):
    def setUp(self) -> None:
        self.gov = Governor(idle_timeout=0.2, normal_interval=0.02, eco_interval=0.2)
        self.server = EcoServer(self.gov)
        self.server.serve_in_thread()
        self.host, self.port = self.server.address

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def test_concurrent_p99_under_100ms(self) -> None:
        errors: list[Exception] = []

        def worker(count: int) -> None:
            try:
                for _ in range(count):
                    self.assertEqual(send_request(self.host, self.port), "PONG")
            except Exception as exc:  # pragma: no cover - 仅在失败时记录
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(50,)) for _ in range(8)]
        start = time.perf_counter()
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        duration = time.perf_counter() - start

        self.assertEqual(errors, [])
        self.assertEqual(self.server.latency.count, 400)
        self.assertLess(self.server.latency.p99, 0.1)
        self.assertLess(duration, 10.0)


if __name__ == "__main__":
    unittest.main()
