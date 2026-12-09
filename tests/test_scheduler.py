import threading
import time
import unittest

from lsm_compaction import FileState, LSMStore, plan_adjacent_level
from lsm_compaction.scheduler import CompactionOrchestrator


def _seed(store: LSMStore, records: int, shards: int, files_per_job: int) -> None:
    keys_by_shard: list[list[int]] = [[] for _ in range(shards)]
    for key in range(records):
        keys_by_shard[store.shard_for(key)].append(key)
    for shard, keys in enumerate(keys_by_shard):
        chunk_size = max(1, len(keys) // files_per_job)
        for index in range(files_per_job):
            start = index * chunk_size
            end = len(keys) if index == files_per_job - 1 else start + chunk_size
            chunk = keys[start:end]
            payload = {key: (key, key) for key in chunk}
            table = store.manifest.register_temp(
                shard=shard,
                level=0,
                keys=chunk,
                size_bytes=len(chunk) * store.record_size,
                job_id=None,
                parents=(),
            )
            store._payloads[table.file_id] = payload
            store.manifest.transition(table.file_id, FileState.ACTIVE)


class SchedulerTest(unittest.TestCase):
    def test_temp_space_admission_never_exceeds_budget(self) -> None:
        store = LSMStore(shard_count=4, io_bytes_per_second=2_000_000)
        _seed(store, records=2000, shards=4, files_per_job=5)
        jobs = plan_adjacent_level(store, 0, 5, 1)
        initial_active_bytes = store.active_dataset_bytes()
        one_job_bytes = jobs[0].bytes_in
        # Budget allows one job but rejects stacking a second concurrent one.
        ratio = (one_job_bytes * 1.25) / initial_active_bytes
        orchestrator = CompactionOrchestrator(
            store,
            max_parallel_groups=4,
            temp_space_limit_ratio=ratio,
            retention_seconds=0.0,
        )
        orchestrator.submit(jobs)
        orchestrator.run_to_completion()
        orchestrator.force_reap_all()
        limit = int(initial_active_bytes * ratio)
        self.assertLessEqual(orchestrator.temp_peak[0], limit)
        self.assertGreater(orchestrator.temp_rejections, 0)
        self.assertEqual(len(orchestrator.failed()), 0)

    def test_single_oversized_job_is_never_deadlocked(self) -> None:
        store = LSMStore(shard_count=1, io_bytes_per_second=10_000_000)
        _seed(store, records=200, shards=1, files_per_job=2)
        jobs = plan_adjacent_level(store, 0, 2, 1)
        orchestrator = CompactionOrchestrator(
            store,
            max_parallel_groups=1,
            temp_space_limit_ratio=0.001,
            retention_seconds=0.0,
        )
        orchestrator.submit(jobs)
        orchestrator.run_to_completion()
        orchestrator.force_reap_all()
        self.assertEqual(len(orchestrator.failed()), 0)
        self.assertEqual(len(orchestrator.succeeded()), 1)

    def test_retention_boundary_matches_configured_window(self) -> None:
        store = LSMStore(shard_count=1)
        _seed(store, records=200, shards=1, files_per_job=2)
        jobs = plan_adjacent_level(store, 0, 2, 1)
        retention = 120.0
        orchestrator = CompactionOrchestrator(
            store,
            max_parallel_groups=1,
            retention_seconds=retention,
        )
        orchestrator.submit(jobs)
        orchestrator.run_to_completion()
        retired = store.manifest.files_in_state(FileState.RETIRED)
        self.assertEqual(len(retired), 2)
        now = time.monotonic()
        for table in retired:
            table.retired_at = now - retention + 0.001
        self.assertEqual(orchestrator.reap_once(), 0)
        for table in retired:
            table.retired_at = now - retention
        self.assertEqual(orchestrator.reap_once(), 2)

    def test_reaper_respects_retention_window(self) -> None:
        store = LSMStore(shard_count=2)
        _seed(store, records=400, shards=2, files_per_job=2)
        jobs = plan_adjacent_level(store, 0, 2, 1)
        retention = 0.15
        orchestrator = CompactionOrchestrator(
            store,
            max_parallel_groups=1,
            retention_seconds=retention,
        )
        orchestrator.submit(jobs)
        orchestrator.run_to_completion()
        self.assertEqual(store.manifest.state_counts()[FileState.RETIRED.value], 4)
        self.assertEqual(orchestrator.reap_once(), 0)
        time.sleep(retention + 0.05)
        self.assertEqual(orchestrator.reap_once(), 4)
        self.assertEqual(store.manifest.state_counts()[FileState.DELETED.value], 4)
        self.assertLessEqual(store.manifest.max_delete_delay(), 120.0)

    def test_concurrent_queries_see_consistent_keyspace(self) -> None:
        store = LSMStore(shard_count=4, io_bytes_per_second=3_000_000)
        records = 4000
        _seed(store, records=records, shards=4, files_per_job=5)
        jobs = plan_adjacent_level(store, 0, 5, 1)
        orchestrator = CompactionOrchestrator(
            store,
            max_parallel_groups=3,
            temp_space_limit_ratio=0.6,
            retention_seconds=0.02,
        )
        orchestrator.submit(jobs)
        errors = []
        stop = threading.Event()

        def reader() -> None:
            for key in range(records):
                if stop.is_set():
                    return
                try:
                    self.assertEqual(store.get(key), key)
                except Exception as exc:  # pragma: no cover - failure path
                    errors.append(exc)

        threads = [threading.Thread(target=reader) for _ in range(3)]
        orchestrator.start_reaper(poll_interval=0.005)
        for thread in threads:
            thread.start()
        orchestrator.run_to_completion()
        stop.set()
        for thread in threads:
            thread.join(timeout=10)
        orchestrator.stop_reaper()
        orchestrator.force_reap_all()
        self.assertEqual(errors, [])
        self.assertGreaterEqual(orchestrator.max_active_groups, 2)
        self.assertEqual(len(orchestrator.failed()), 0)


if __name__ == "__main__":
    unittest.main()
