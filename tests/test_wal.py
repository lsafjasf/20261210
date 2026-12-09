import os
import tempfile
import unittest

from walstore import CommitBoundaryMode, KVStore, StopReason
from walstore.wal import MAGIC, WalWriter, encode_frame, recover


def put(key, value):
    return (0, key, value)


def delete(key):
    return (1, key, b"")


class WalTestBase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.path = os.path.join(self.dir, "wal.log")

    def write_committed(self, count, ops_per_txn=2):
        writer = WalWriter(self.path)
        for txid in range(count):
            ops = [
                put(f"k{txid}-{i}".encode(), f"v{txid}-{i}".encode())
                for i in range(ops_per_txn)
            ]
            writer.commit(txid, ops)
        writer.close()
        return os.path.getsize(self.path)


class AtomicFrameRecoveryTest(WalTestBase):
    def test_clean_log_recovers_all(self):
        self.write_committed(10)
        result = recover(self.path)
        self.assertEqual(result.stop_reason, StopReason.CLEAN_EOF)
        self.assertEqual(len(result.transactions), 10)
        self.assertEqual(result.repaired_bytes, 0)

    def test_truncated_frame_tail_excluded(self):
        committed_size = self.write_committed(10)
        with open(self.path, "ab") as fp:
            fp.write(encode_frame(10, [put(b"torn", b"tail")])[:37])
        result = recover(self.path)
        self.assertEqual(result.stop_reason, StopReason.TRUNCATED_FRAME)
        self.assertEqual(len(result.transactions), 10)
        self.assertEqual(result.valid_end, committed_size)
        self.assertEqual(result.repaired_bytes, 37)
        self.assertEqual(os.path.getsize(self.path), committed_size)

    def test_truncated_header_tail_excluded(self):
        committed_size = self.write_committed(5)
        with open(self.path, "ab") as fp:
            fp.write(MAGIC[:3])
        result = recover(self.path)
        self.assertEqual(result.stop_reason, StopReason.TRUNCATED_HEADER)
        self.assertEqual(len(result.transactions), 5)
        self.assertEqual(result.valid_end, committed_size)

    def test_crc_mismatch_stops_recovery(self):
        committed_size = self.write_committed(5)
        frame = bytearray(encode_frame(5, [put(b"bad", b"frame")]))
        frame[-1] ^= 0xFF
        with open(self.path, "ab") as fp:
            fp.write(frame)
        result = recover(self.path)
        self.assertEqual(result.stop_reason, StopReason.CRC_MISMATCH)
        self.assertEqual(len(result.transactions), 5)
        self.assertEqual(result.valid_end, committed_size)

    def test_bad_magic_stops_recovery(self):
        self.write_committed(3)
        with open(self.path, "ab") as fp:
            fp.write(b"XXXX" + b"\x00" * 32)
        result = recover(self.path)
        self.assertEqual(result.stop_reason, StopReason.BAD_MAGIC)
        self.assertEqual(len(result.transactions), 3)

    def test_deferred_truncation_leaves_file(self):
        committed_size = self.write_committed(4)
        with open(self.path, "ab") as fp:
            fp.write(encode_frame(4, [put(b"x", b"y")])[:11])
        size_with_tail = os.path.getsize(self.path)
        result = recover(self.path, truncate=False)
        self.assertEqual(len(result.transactions), 4)
        self.assertEqual(os.path.getsize(self.path), size_with_tail)
        self.assertEqual(result.valid_end, committed_size)

    def test_empty_log(self):
        open(self.path, "wb").close()
        result = recover(self.path)
        self.assertEqual(result.stop_reason, StopReason.CLEAN_EOF)
        self.assertEqual(len(result.transactions), 0)

    def test_only_garbage_recovers_nothing(self):
        with open(self.path, "wb") as fp:
            fp.write(b"\xde\xad\xbe\xef" * 8)
        result = recover(self.path)
        self.assertEqual(len(result.transactions), 0)
        self.assertEqual(result.valid_end, 0)


class RecordStreamRecoveryTest(WalTestBase):
    MODE = CommitBoundaryMode.RECORD_STREAM

    def write_stream(self, committed, dangling_ops=0):
        writer = WalWriter(self.path, mode=self.MODE)
        for txid in range(committed):
            writer.begin(txid)
            writer.append_op(0, f"k{txid}".encode(), b"v")
            writer.commit(txid)
        if dangling_ops:
            writer.begin(committed)
            for _ in range(dangling_ops):
                writer.append_op(0, b"dangling", b"x")
        writer.close()

    def test_committed_prefix_only(self):
        self.write_stream(6, dangling_ops=2)
        result = recover(self.path, mode=self.MODE)
        self.assertEqual(result.stop_reason, StopReason.MISSING_COMMIT)
        self.assertEqual(len(result.transactions), 6)
        self.assertGreater(result.repaired_bytes, 0)

    def test_valid_end_tracks_last_commit(self):
        self.write_stream(6, dangling_ops=2)
        # Rebuild a clean log to learn the exact committed size.
        os.remove(self.path)
        self.write_stream(6)
        committed_size = os.path.getsize(self.path)
        writer = WalWriter(self.path, mode=self.MODE)
        writer.begin(6)
        writer.append_op(0, b"dangling", b"x")
        writer.close()
        result = recover(self.path, mode=self.MODE)
        self.assertEqual(result.valid_end, committed_size)
        self.assertEqual(os.path.getsize(self.path), committed_size)

    def test_clean_stream(self):
        self.write_stream(4)
        result = recover(self.path, mode=self.MODE)
        self.assertEqual(result.stop_reason, StopReason.CLEAN_EOF)
        self.assertEqual(len(result.transactions), 4)

    def test_torn_commit_record(self):
        self.write_stream(3)
        with open(self.path, "ab") as fp:
            fp.write(b"\x01\x02\x03")
        result = recover(self.path, mode=self.MODE)
        self.assertEqual(len(result.transactions), 3)


class KVStoreTest(WalTestBase):
    def test_recovered_state_matches_committed_prefix(self):
        store = KVStore(self.path)
        store.open_writer()
        expected = {}
        for txid in range(20):
            key = f"key{txid % 7}".encode()
            value = f"value{txid}".encode()
            store.commit([put(key, value)])
            expected[key] = value
        store.close()
        with open(self.path, "ab") as fp:
            fp.write(encode_frame(20, [put(b"torn", b"x")])[:19])
        recovered = KVStore(self.path)
        recovered.recover()
        for key, value in expected.items():
            self.assertEqual(recovered.get(key), value)
        self.assertIsNone(recovered.get(b"torn"))
        self.assertEqual(recovered.last_recovery.count, 20)
        self.assertEqual(recovered.wrong_commits, 0)

    def test_deletes_applied(self):
        store = KVStore(self.path)
        store.open_writer()
        store.commit([put(b"a", b"1")])
        store.commit([delete(b"a")])
        store.close()
        recovered = KVStore(self.path)
        recovered.recover()
        self.assertIsNone(recovered.get(b"a"))

    def test_digest_deterministic(self):
        store = KVStore(self.path)
        store.open_writer()
        store.commit([put(b"b", b"2"), put(b"a", b"1")])
        store.close()
        self.assertEqual(store.state_digest(), store.state_digest())

    def test_wrong_commits_detected(self):
        writer = WalWriter(self.path)
        for txid in (0, 1, 5):  # txid 5 breaks the commit sequence
            writer.commit(txid, [put(b"k", b"v")])
        writer.close()
        store = KVStore(self.path)
        store.recover()
        self.assertEqual(store.wrong_commits, 1)
        self.assertEqual(store.last_recovery.count, 3)

    def test_streaming_recovery_does_not_retain_transactions(self):
        self.write_committed(50)
        store = KVStore(self.path)
        store.recover()
        self.assertEqual(store.last_recovery.transactions, [])
        self.assertEqual(store.last_recovery.count, 50)


if __name__ == "__main__":
    unittest.main()
