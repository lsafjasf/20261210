import time
import unittest

from eco_mode.governor import Governor, Mode
from eco_mode.scheduler import FixedRateTask, Scheduler
from eco_mode.server import EcoServer, send_request


class EcoServerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.gov = Governor(
            idle_timeout=0.2,
            normal_interval=0.02,
            eco_interval=0.2,
            recovery_budget=0.1,
        )
        self.runs = 0

        def timer_job() -> None:
            self.runs += 1

        self.task = FixedRateTask("heartbeat", 0.05, timer_job)
        self.scheduler = Scheduler(self.gov, [self.task])
        self.server = EcoServer(self.gov)
        self.scheduler.start()
        self.server.serve_in_thread()
        self.host, self.port = self.server.address

    def tearDown(self) -> None:
        self.scheduler.stop()
        self.server.shutdown()
        self.server.server_close()

    def test_request_wakes_eco_within_budget(self) -> None:
        time.sleep(0.5)
        self.assertIs(self.gov.mode, Mode.ECO)

        start = time.perf_counter()
        reply = send_request(self.host, self.port)
        wake_elapsed = time.perf_counter() - start

        self.assertEqual(reply, "PONG")
        self.assertIs(self.gov.mode, Mode.NORMAL)
        self.assertLess(wake_elapsed, 0.1)
        recovered = self.gov.mark_recovered()
        self.assertIsNotNone(recovered)
        self.assertLessEqual(recovered, 0.1)

    def test_p99_under_100ms_and_zero_missed(self) -> None:
        time.sleep(0.4)
        for _ in range(200):
            self.assertEqual(send_request(self.host, self.port), "PONG")

        self.assertGreaterEqual(self.server.latency.count, 200)
        self.assertLess(self.server.latency.p99, 0.1)
        self.assertEqual(self.scheduler.missed_total(), 0)


if __name__ == "__main__":
    unittest.main()
