import unittest

from lsm_compaction import FileState, JobStatus, LSMStore, plan_adjacent_level
from lsm_compaction.scheduler import CompactionOrchestrator


class StoreCompactionTest(unittest.TestCase):
    def setUp(self) -> None:
        self.records = 4000
        self.shards = 4
        self.files_per_job = 5

    def _store(self) -> LSMStore:
        store = LSMStore(shard_count=self.shards, io_bytes_per_second=10_000_000)
        payload_by_shard: list[list[int]] = [[] for _ in range(self.shards)]
        for key in range(self.records):
            payload_by_shard[store.shard_for(key)].append(key)
        for shard, keys in enumerate(payload_by_shard):
            chunk_size = max(1, len(keys) // self.files_per_job)
            for index in range(self.files_per_job):
                start = index * chunk_size
                end = len(keys) if index == self.files_per_job - 1 else start + chunk_size
                chunk = keys[start:end]
                payload = {key: (key, key + 1) for key in chunk}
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
        return store

    def test_point_queries_before_and_after(self) -> None:
        store = self._store()
        self.assertEqual(store.get(123), 124)
        jobs = plan_adjacent_level(store, 0, self.files_per_job, 1)
        self.assertEqual(len(jobs), self.shards)
        orchestrator = CompactionOrchestrator(store, max_parallel_groups=2, retention_seconds=0.0)
        orchestrator.submit(jobs)
        orchestrator.run_to_completion()
        orchestrator.force_reap_all()
        for key in range(self.records):
            self.assertEqual(store.get(key), key + 1)
        self.assertEqual(len(orchestrator.failed()), 0)

    def test_output_published_before_inputs_retire(self) -> None:
        store = self._store()
        jobs = plan_adjacent_level(store, 0, self.files_per_job, 1)
        orchestrator = CompactionOrchestrator(store, max_parallel_groups=1, retention_seconds=10.0)
        orchestrator.submit(jobs)
        orchestrator.run_to_completion()
        states = store.manifest.state_counts()
        self.assertEqual(states[FileState.RETIRED.value], self.shards * self.files_per_job)
        self.assertEqual(states[FileState.ACTIVE.value], self.shards)
        self.assertEqual(store.manifest.max_delete_delay(), 0.0)

    def test_adjacent_levels_chain(self) -> None:
        store = self._store()
        first = plan_adjacent_level(store, 0, self.files_per_job, 1)
        orchestrator = CompactionOrchestrator(store, max_parallel_groups=2, retention_seconds=0.0)
        orchestrator.submit(first)
        orchestrator.run_to_completion()
        orchestrator.force_reap_all()
        second = plan_adjacent_level(store, 1, 1, len(first) + 1)
        self.assertEqual(len(second), self.shards)
        self.assertTrue(all(job.output_level == 2 for job in second))
        orchestrator.submit(second)
        orchestrator.run_to_completion()
        orchestrator.force_reap_all()
        for key in range(self.records):
            store.get(key)
        self.assertTrue(all(job.status is JobStatus.SUCCEEDED for job in orchestrator.jobs))

    def test_memtable_flush_and_overwrite(self) -> None:
        store = LSMStore(shard_count=2)
        store.put(1, 10, sequence=1)
        store.put(1, 20, sequence=2)
        table = store.flush_memtable(store.shard_for(1))
        self.assertIsNotNone(table)
        self.assertEqual(store.get(1), 20)
        store.put(1, 30, sequence=3)
        self.assertEqual(store.get(1), 30)


if __name__ == "__main__":
    unittest.main()
