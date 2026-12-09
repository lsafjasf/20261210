import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from checkpoint_recovery.checkpoint import CheckpointCorrupt, CheckpointStore
from checkpoint_recovery.faults import CRASH_POINTS, CrashPlan
from checkpoint_recovery.pipeline import CheckpointPipeline, build_workload
from checkpoint_recovery.processor import (
    CancelToken,
    GroupDefinition,
    GroupProcessor,
    RecoveryBudgetExceeded,
    SimulatedPowerLoss,
    StageContext,
    StageOutcome,
)
from checkpoint_recovery.sink import EffectRecord, InMemoryEffectSink

ROOT = Path(__file__).resolve().parents[1]
TEST_TMP = ROOT / ".tmp" / "test-runs"
TEST_TMP.mkdir(parents=True, exist_ok=True)


def make_temp_dir(prefix: str) -> Path:
    return Path(tempfile.mkdtemp(prefix=prefix, dir=TEST_TMP))


class CheckpointStoreTests(unittest.TestCase):
    def test_atomic_roundtrip_and_checksum(self) -> None:
        directory = make_temp_dir("cp-store-")
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        store = CheckpointStore(directory / "checkpoint")
        store.begin_group(7, 140, 3)
        store.mark_stage_completed("digest-0")
        store.mark_stage_completed("digest-1")
        store.mark_stage_completed("digest-2")
        state = store.commit_group(7, 140)
        self.assertIsNone(state.pending)
        self.assertEqual((state.committed_group_id, state.committed_position), (7, 140))

        reopened = CheckpointStore(directory / "checkpoint")
        self.assertEqual(reopened.state.committed_group_id, 7)
        self.assertEqual(reopened.state.committed_position, 140)

    def test_tampered_checkpoint_is_rejected(self) -> None:
        directory = make_temp_dir("cp-tamper-")
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        store = CheckpointStore(directory / "checkpoint")
        store.begin_group(1, 10, 2)
        path = store.path
        data = json.loads(path.read_text(encoding="utf-8"))
        data["committed_position"] = 999
        path.write_text(json.dumps(data), encoding="utf-8")
        with self.assertRaises(CheckpointCorrupt):
            CheckpointStore(directory / "checkpoint")

    def test_commit_requires_all_stages(self) -> None:
        directory = make_temp_dir("cp-incomplete-")
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        store = CheckpointStore(directory / "checkpoint")
        store.begin_group(1, 10, 3)
        store.mark_stage_completed("d0")
        with self.assertRaises(Exception):
            store.commit_group(1, 10)


class CrashPointRecoveryTests(unittest.TestCase):
    def assert_workload_complete(self, root: Path, workload) -> dict:
        pipeline = CheckpointPipeline(root, workload)
        try:
            report = pipeline.recover(deadline_seconds=15.0)
            result = pipeline.verify()
            metrics = pipeline.storage_metrics()
        finally:
            pipeline.close()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["delivery_count"], workload.total_records)
        self.assertEqual(result["publish_count"], workload.group_count)
        self.assertEqual(result["missing_count"], 0)
        self.assertEqual(result["payload_mismatches"], 0)
        self.assertFalse(report.cancelled)
        self.assertLess(report.elapsed_seconds, 15.0)
        self.assertLessEqual(metrics["checkpoint_overhead_ratio"], 0.10)
        return result

    def test_every_stage_boundary_restarts_without_loss_or_duplicates(self) -> None:
        for point in CRASH_POINTS:
            with self.subTest(crash_point=point):
                root = make_temp_dir(f"crash-{point}-")
                workload = build_workload(group_count=4, records_per_group=32, value_size=128)
                plan = CrashPlan(point=point, group_id=2, exit_process=False)
                crashed_pipeline = CheckpointPipeline(root, workload, crash_plan=plan)
                try:
                    with self.assertRaises(SimulatedPowerLoss):
                        crashed_pipeline.run()
                finally:
                    crashed_pipeline.close()
                self.assertTrue(plan.crashed, f"crash point {point} was not reached")
                self.assert_workload_complete(root, workload)

                reopened = CheckpointPipeline(root, workload)
                try:
                    second = reopened.recover(15.0)
                    result = reopened.verify()
                finally:
                    reopened.close()
                self.assertEqual(second.groups_completed, 0)
                self.assertEqual(second.stages_completed, 0)
                self.assertTrue(result["ok"])

    def test_repeated_half_completions_converge(self) -> None:
        root = make_temp_dir("repeated-crash-")
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        workload = build_workload(group_count=6, records_per_group=12, value_size=96)
        points = list(CRASH_POINTS)
        for cycle in range(12):
            point = points[cycle % len(points)]
            plan = CrashPlan(point=point, group_id=None, exit_process=False)
            pipeline = CheckpointPipeline(root, workload, crash_plan=plan)
            try:
                if plan.point is not None:
                    try:
                        pipeline.run()
                    except SimulatedPowerLoss:
                        self.assertTrue(plan.crashed)
                    else:
                        self.assertFalse(plan.crashed)
            finally:
                pipeline.close()
        self.assert_workload_complete(root, workload)


class CancellationAndBudgetTests(unittest.TestCase):
    def test_cancellation_after_stage_checkpoint_resumes_at_next_stage(self) -> None:
        directory = make_temp_dir("cancel-boundary-")
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        checkpoint_path = directory / "checkpoint"
        group = GroupDefinition(group_id=1, position=10, items=())
        token = CancelToken()
        first_calls = {"stage0": 0, "stage1": 0}

        def first_stage(context: StageContext) -> StageOutcome:
            first_calls["stage0"] += 1
            token.cancel()
            return StageOutcome(digest="stage-zero-digest")

        def second_stage(context: StageContext) -> StageOutcome:
            first_calls["stage1"] += 1
            return StageOutcome(
                digest="stage-one-digest",
                effects=(EffectRecord(key="effect:1", kind="test", payload=b"value"),),
            )

        first_store = CheckpointStore(checkpoint_path)
        first_sink = InMemoryEffectSink()
        first_processor = GroupProcessor(
            first_store,
            [first_stage, second_stage],
            sink=first_sink,
            groups=[group],
        )
        report = first_processor.run(cancel_token=token)
        self.assertTrue(report.cancelled)
        self.assertEqual(first_store.state.pending.stage_cursor, 1)
        self.assertEqual(first_calls, {"stage0": 1, "stage1": 0})

        second_store = CheckpointStore(checkpoint_path)
        second_sink = InMemoryEffectSink()
        replay_calls = {"stage0": 0, "stage1": 0}

        def replay_stage_zero(context: StageContext) -> StageOutcome:
            replay_calls["stage0"] += 1
            raise AssertionError("completed stage must not run again")

        def replay_stage_one(context: StageContext) -> StageOutcome:
            replay_calls["stage1"] += 1
            return StageOutcome(
                digest="stage-one-digest",
                effects=(EffectRecord(key="effect:1", kind="test", payload=b"value"),),
            )

        second_processor = GroupProcessor(
            second_store,
            [replay_stage_zero, replay_stage_one],
            sink=second_sink,
            groups=[group],
        )
        recovery = second_processor.recover(deadline_seconds=15.0)
        self.assertFalse(recovery.cancelled)
        self.assertEqual(replay_calls, {"stage0": 0, "stage1": 1})
        self.assertEqual(second_sink.applied_keys, {"effect:1"})
        self.assertEqual(second_store.state.committed_group_id, 1)
        self.assertEqual(second_store.state.committed_position, 10)

    def test_deadline_is_enforced(self) -> None:
        directory = make_temp_dir("deadline-")
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        store = CheckpointStore(directory / "checkpoint")

        def slow_stage(context: StageContext) -> StageOutcome:
            time.sleep(0.02)
            context.check_deadline()
            return StageOutcome()

        processor = GroupProcessor(
            store,
            [slow_stage],
            groups=[GroupDefinition(group_id=1, position=1)],
        )
        with self.assertRaises(RecoveryBudgetExceeded):
            processor.run(deadline_seconds=0.001)


class SubprocessAndScaleTests(unittest.TestCase):
    def test_real_subprocess_crash_and_recover(self) -> None:
        root = make_temp_dir("subprocess-crash-")
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        env["TMPDIR"] = str(TEST_TMP)
        base_command = [
            sys.executable,
            "-m",
            "checkpoint_recovery.cli",
        ]
        crash = subprocess.run(
            base_command + [
                "run",
                "--root",
                str(root),
                "--groups",
                "3",
                "--records",
                "16",
                "--value-size",
                "128",
                "--seed",
                "42",
                "--crash-point",
                "publish_checkpointed",
                "--crash-group",
                "1",
            ],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(crash.returncode, 87, crash.stderr)
        recovery = subprocess.run(
            base_command + [
                "recover",
                "--root",
                str(root),
                "--groups",
                "3",
                "--records",
                "16",
                "--value-size",
                "128",
                "--seed",
                "42",
                "--deadline",
                "15",
            ],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(recovery.returncode, 0, recovery.stderr)
        payload = json.loads(recovery.stdout.strip().splitlines()[-1])
        self.assertTrue(payload["verify"]["ok"], payload)
        self.assertEqual(payload["verify"]["delivery_count"], 48)
        self.assertEqual(payload["verify"]["publish_count"], 3)
        self.assertLess(payload["recovery_elapsed_seconds"], 15.0)
        self.assertLessEqual(payload["storage"]["checkpoint_overhead_ratio"], 0.10)

    def test_default_scale_meets_budget(self) -> None:
        root = make_temp_dir("scale-budget-")
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        workload = build_workload(group_count=64, records_per_group=64, value_size=128)
        pipeline = CheckpointPipeline(root, workload)
        try:
            report = pipeline.recover(deadline_seconds=15.0)
            result = pipeline.verify()
            metrics = pipeline.storage_metrics()
        finally:
            pipeline.close()
        self.assertTrue(result["ok"], result)
        self.assertLess(report.elapsed_seconds, 15.0)
        self.assertLessEqual(metrics["checkpoint_overhead_ratio"], 0.10)
        self.assertEqual(result["delivery_count"], workload.total_records)
