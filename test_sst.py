"""Unit tests for the SST partial-fault isolation mode."""

import os
import shutil
import tempfile
import unittest

import sst


def make_items(n, value_size=64):
    return [(f"key{i:08d}".encode(), bytes([i % 253]) * value_size) for i in range(n)]


class RegionFaultyFile:
    """File wrapper that raises OSError when a read overlaps a fault region."""

    def __init__(self, path, fault_start, fault_end):
        self._fh = open(path, "rb")
        self.fault_start = fault_start
        self.fault_end = fault_end

    def seek(self, pos, whence=os.SEEK_SET):
        return self._fh.seek(pos, whence)

    def tell(self):
        return self._fh.tell()

    def read(self, n=-1):
        pos = self._fh.tell()
        end = pos + (n if n >= 0 else 1 << 60)
        if pos < self.fault_end and end > self.fault_start:
            raise OSError("simulated unreadable region")
        return self._fh.read(n)

    def close(self):
        pass  # keep underlying file open; reader uses `with` on us

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    def really_close(self):
        self._fh.close()


class SSTIsolationTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="sst-test-")
        self.path = os.path.join(self.dir, "data.sst")
        self.items = make_items(3000)
        self.index = sst.SSTWriter(self.path).write(iter(self.items))

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def corrupt_byte(self, offset):
        with open(self.path, "r+b") as fh:
            fh.seek(offset)
            orig = fh.read(1)
            fh.seek(offset)
            fh.write(bytes([orig[0] ^ 0xFF]))

    def test_roundtrip_healthy_file(self):
        reader = sst.SSTReader(self.path)
        isolated = reader.scan("isolation")
        baseline = reader.scan("baseline")
        self.assertEqual(isolated.records, self.items)
        self.assertEqual(baseline.records, self.items)
        self.assertEqual(isolated.faults, [])
        self.assertEqual(isolated.stats.blocks_served, len(self.index))

    def test_payload_corruption_reports_exact_scope(self):
        meta = self.index[2]
        self.corrupt_byte(meta.offset + sst.HEADER_SIZE + 5)
        result = sst.SSTReader(self.path).scan("isolation")
        self.assertEqual(len(result.faults), 1)
        fault = result.faults[0]
        self.assertEqual(fault.block_id, meta.block_id)
        self.assertEqual(fault.reason, sst.REASON_PAYLOAD_CHECKSUM)
        self.assertEqual(fault.affected_range, (meta.first_key, meta.last_key))

    def test_header_checksum_corruption(self):
        meta = self.index[1]
        self.corrupt_byte(meta.offset + 8)  # payload_crc field -> header crc mismatch
        result = sst.SSTReader(self.path).scan("isolation")
        self.assertEqual(len(result.faults), 1)
        self.assertEqual(result.faults[0].reason, sst.REASON_HEADER_CHECKSUM)
        self.assertEqual(result.faults[0].block_id, meta.block_id)

    def test_bad_block_magic(self):
        meta = self.index[0]
        with open(self.path, "r+b") as fh:
            fh.seek(meta.offset)
            fh.write(b"XXXX")
        result = sst.SSTReader(self.path).scan("isolation")
        self.assertEqual(len(result.faults), 1)
        self.assertEqual(result.faults[0].reason, sst.REASON_BAD_MAGIC)
        self.assertEqual(result.faults[0].block_id, 0)

    def test_unreadable_block_is_skipped_and_reported(self):
        meta = self.index[3]
        faulty = RegionFaultyFile(self.path, meta.offset, meta.offset + meta.size)
        self.addCleanup(faulty.really_close)
        result = sst.SSTReader(self.path, fileobj=faulty).scan("isolation")
        self.assertEqual(len(result.faults), 1)
        self.assertEqual(result.faults[0].reason, sst.REASON_UNREADABLE)
        self.assertEqual(result.faults[0].block_id, meta.block_id)
        self.assertEqual(result.faults[0].affected_range, (meta.first_key, meta.last_key))

    def test_no_unverified_data_returned(self):
        meta = self.index[2]
        self.corrupt_byte(meta.offset + sst.HEADER_SIZE + 5)
        result = sst.SSTReader(self.path).scan("isolation")
        served = {k for k, _ in result.records}
        fault_lo, fault_hi = result.faults[0].affected_range
        leaked = {k for k in served if fault_lo <= k <= fault_hi}
        self.assertEqual(leaked, set())
        expected_loss = sum(1 for k, _ in self.items if fault_lo <= k <= fault_hi)
        self.assertEqual(len(result.records), len(self.items) - expected_loss)

    def test_all_healthy_blocks_served(self):
        meta = self.index[2]
        self.corrupt_byte(meta.offset + sst.HEADER_SIZE + 5)
        result = sst.SSTReader(self.path).scan("isolation")
        self.assertEqual(result.stats.blocks_served, len(self.index) - 1)
        self.assertEqual(result.stats.blocks_verified, len(self.index) - 1)

    def test_baseline_mode_fails_fast_on_unreadable_block(self):
        meta = self.index[1]
        faulty = RegionFaultyFile(self.path, meta.offset, meta.offset + meta.size)
        self.addCleanup(faulty.really_close)
        with self.assertRaises(sst.SSTError):
            sst.SSTReader(self.path, fileobj=faulty).scan("baseline")

    def test_footer_corruption_raises(self):
        size = os.path.getsize(self.path)
        self.corrupt_byte(size - sst.TRAILER_STRUCT.size - 2)
        with self.assertRaises(sst.SSTError):
            sst.SSTReader(self.path)


if __name__ == "__main__":
    unittest.main()
