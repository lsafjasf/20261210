import unittest

from lsm_compaction.device import VirtualBlockDevice


class VirtualBlockDeviceTest(unittest.TestCase):
    def test_parallel_slots_reduce_virtual_time(self) -> None:
        request_bytes = 1_000_000
        serial = VirtualBlockDevice(bytes_per_second=100_000_000, queue_depth=1, fixed_latency_seconds=0.0)
        parallel = VirtualBlockDevice(bytes_per_second=100_000_000, queue_depth=4, fixed_latency_seconds=0.0)
        for _ in range(16):
            serial.charge(request_bytes)
            parallel.charge(request_bytes)
        self.assertAlmostEqual(serial.virtual_time(), parallel.virtual_time() * 4, places=6)

    def test_fixed_latency_charged_per_request(self) -> None:
        device = VirtualBlockDevice(bytes_per_second=1e18, queue_depth=1, fixed_latency_seconds=0.002)
        device.charge(10)
        self.assertAlmostEqual(device.virtual_time(), 0.002, places=6)

    def test_reset_zeroes_clock(self) -> None:
        device = VirtualBlockDevice(bytes_per_second=1_000, queue_depth=2)
        device.charge(5_000)
        self.assertGreater(device.virtual_time(), 0.0)
        device.reset()
        self.assertEqual(device.virtual_time(), 0.0)


if __name__ == "__main__":
    unittest.main()
