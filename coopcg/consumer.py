"""Consumer member with cooperative hand-off and at-least-once delivery."""

from __future__ import annotations

import threading
import time

from .broker import FencedError


class Consumer:
    def __init__(
        self,
        member_id: str,
        broker,
        coordinator,
        metrics,
        *,
        batch_size: int = 50,
        commit_every: int = 2,
        heartbeat_interval: float = 0.05,
        poll_interval: float = 0.002,
        processing_time: float = 0.0,
        fail_after_processed: int | None = None,
    ):
        self.member_id = member_id
        self.broker = broker
        self.coordinator = coordinator
        self.metrics = metrics
        self.batch_size = batch_size
        self.commit_every = commit_every
        self.heartbeat_interval = heartbeat_interval
        self.poll_interval = poll_interval
        self.processing_time = processing_time
        self.fail_after_processed = fail_after_processed
        self._processed_total = 0

        self.assignment: set[int] = set()
        self.positions: dict[int, int] = {}
        self._epoch = -1
        self._stopping = False
        self._crashed = False
        self._last_heartbeat = 0.0
        self.thread: threading.Thread | None = None

    def start(self) -> "Consumer":
        self.thread = threading.Thread(
            target=self.run, name=f"consumer-{self.member_id}", daemon=True
        )
        self.thread.start()
        return self

    def request_stop(self) -> None:
        self._stopping = True

    def join(self, timeout: float | None = None) -> None:
        if self.thread is not None:
            self.thread.join(timeout=timeout)

    def crash(self) -> None:
        """Hard failure: thread stops without revoke, flush or leave."""
        self._crashed = True
        try:
            self.coordinator.mark_failed(self.member_id)
        except Exception:
            pass

    def freeze(self) -> None:
        """Abrupt freeze: stop heartbeats/work but send no failure signal.

        The coordinator detects the member through the session timeout, which
        redelivers processed-but-uncommitted records (at-least-once).
        """
        self._crashed = True

    def arm_mid_batch_failure(self, after_records: int) -> None:
        """Freeze automatically after processing this many records.

        Used to deterministically strand a processed-but-uncommitted window.
        """
        self.fail_after_processed = after_records

    def run(self) -> None:
        response = self.coordinator.join(self.member_id)
        self._apply_join(response)

        while not self._stopping:
            if self._crashed:
                # Hard failure: stop all liveness and work so the
                # coordinator's session reaper detects the member.
                time.sleep(self.poll_interval)
                continue
            try:
                # Check membership on every loop so rebalance ACK latency is
                # independent of the heartbeat interval and batch duration.
                self._poll_heartbeat(force=True)
                if not self.assignment:
                    time.sleep(self.poll_interval)
                    continue
                made_progress = self._do_work()
                if not made_progress:
                    time.sleep(self.poll_interval)
            except FencedError:
                # The group moved on without us: re-sync instead of dying.
                if self._crashed or self._stopping:
                    return
                response = self.coordinator.join(self.member_id)
                self._apply_join(response)

        self._graceful_leave()

    def _apply_join(self, response) -> None:
        self._epoch = response.member_epoch
        self.assignment = set(response.assignment)
        for partition in self.assignment:
            self._adopt(partition)

    def _adopt(self, partition: int) -> None:
        # Resume from the last committed position: the basis of zero loss.
        self.positions[partition] = self.broker.committed(partition)

    def _poll_heartbeat(self, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self._last_heartbeat < self.heartbeat_interval:
            return
        self._last_heartbeat = now
        response = self.coordinator.heartbeat(self.member_id, self._epoch)
        if response.rebalancing:
            self._handle_rebalance()
        elif response.member_epoch != self._epoch:
            self._epoch = response.member_epoch
            self.assignment = set(response.assignment)

    def _handle_rebalance(self) -> None:
        response = self.coordinator.heartbeat(self.member_id, self._epoch)
        for partition in response.revocations:
            self.assignment.discard(partition)
            position = self.positions.pop(partition, None)
            if position is not None:
                # Flush before release so the next owner resumes exactly here.
                self.coordinator.commit_offset(
                    self.member_id, self._epoch, partition, position
                )
        self.coordinator.revocation_complete(self.member_id, self._epoch)

        # Block until the generation finalizes; the epoch advances atomically.
        self._epoch = self.coordinator.wait_finalized(self.member_id)
        follow_up = self.coordinator.heartbeat(self.member_id, self._epoch)

        granted = follow_up.assignment - self.assignment
        self.assignment = set(follow_up.assignment)
        for partition in granted:
            self._adopt(partition)

    def _do_work(self) -> bool:
        if self._crashed:
            # Hard failure: no flush, no leave; the reaper detects liveness loss.
            return False
        made_progress = False
        for partition in list(self.assignment):
            offset = self.positions[partition]
            records = self.broker.fetch(partition, offset, self.batch_size)
            if not records:
                continue
            made_progress = True
            uncommitted = 0
            for record_offset in records:
                if self._crashed:
                    return made_progress
                if self.processing_time:
                    time.sleep(self.processing_time)
                self.metrics.record_fetched(partition, record_offset)
                # At-least-once: process first, commit position afterwards.
                self.metrics.record_delivered(partition, record_offset)
                self.positions[partition] = record_offset + 1
                uncommitted += 1
                self._processed_total += 1
                if (
                    self.fail_after_processed is not None
                    and self._processed_total >= self.fail_after_processed
                ):
                    # Freeze before the next commit: the gap is redelivered.
                    self.freeze()
                    return made_progress
                if uncommitted % self.commit_every == 0:
                    self.coordinator.commit_offset(
                        self.member_id,
                        self._epoch,
                        partition,
                        self.positions[partition],
                    )
            if uncommitted % self.commit_every != 0:
                # Batch tail flush: guarantees revocation loses nothing.
                self.coordinator.commit_offset(
                    self.member_id,
                    self._epoch,
                    partition,
                    self.positions[partition],
                )
        return made_progress

    def _graceful_leave(self) -> None:
        for partition in list(self.assignment):
            position = self.positions.get(partition)
            if position is not None:
                try:
                    self.coordinator.commit_offset(
                        self.member_id, self._epoch, partition, position
                    )
                except FencedError:
                    return
        try:
            self.coordinator.leave(self.member_id, self._epoch)
        except FencedError:
            pass
