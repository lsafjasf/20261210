import unittest

from session_migration.models import LoginRequest, SessionRecord, deterministic_id
from session_migration.store import SessionStore


class SessionStoreTest(unittest.TestCase):
    def setUp(self) -> None:
        self.store = SessionStore("instance-a")

    def test_deterministic_id_is_stable(self) -> None:
        first = deterministic_id("sess", "case", 7, 3)
        second = deterministic_id("sess", "case", 7, 3)
        different = deterministic_id("sess", "case", 8, 3)
        self.assertEqual(first, second)
        self.assertTrue(first.startswith("sess-"))
        self.assertNotEqual(first, different)

    def test_same_request_id_creates_one_session(self) -> None:
        request = LoginRequest(
            request_id="req-1",
            login_key="key-1",
            identity_id="user-1",
            generation=3,
            roles=("user", "admin"),
        )
        outcomes = [self.store.login(request) for _ in range(8)]

        self.assertEqual(sum(outcome.created for outcome in outcomes), 1)
        self.assertEqual(sum(outcome.replayed for outcome in outcomes), 7)
        self.assertEqual(self.store.count(), 1)
        session = outcomes[0].session
        self.assertEqual(session.generation, 3)
        self.assertEqual(session.roles, ("user", "admin"))
        self.assertEqual(self.store.read(session.session_id).generation, 3)

    def test_same_login_key_reuses_session_for_new_request(self) -> None:
        first = self.store.login(
            LoginRequest("req-a", "login-key", "user", generation=1)
        )
        second = self.store.login(
            LoginRequest("req-b", "login-key", "user", generation=1)
        )

        self.assertTrue(first.created)
        self.assertTrue(second.key_reused)
        self.assertEqual(first.session.session_id, second.session.session_id)
        self.assertEqual(self.store.count(), 1)
        self.assertEqual(self.store.request_index["req-b"], first.session.session_id)

    def test_heartbeat_updates_counter_and_fingerprint(self) -> None:
        record = SessionRecord(
            session_id="sess-1",
            identity_id="user-1",
            created_at_ns=1,
            updated_at_ns=1,
        )
        self.store.seed(record)
        before = self.store.fingerprint()
        updated, operation = self.store.heartbeat("sess-1", now_ns=10)
        after = self.store.fingerprint()

        self.assertEqual(updated.heartbeat_count, 1)
        self.assertEqual(updated.last_seen_ns, 10)
        self.assertNotEqual(before, after)
        self.assertEqual(operation.seq, 1)

    def test_snapshot_roundtrip_preserves_checksum(self) -> None:
        for index in range(20):
            self.store.seed(
                SessionRecord(
                    session_id=f"sess-{index}",
                    identity_id=f"user-{index}",
                    request_id=f"req-{index}",
                    login_key=f"key-{index}",
                    generation=index % 3 + 1,
                    roles=("user",),
                    heartbeat_count=index,
                    payload="x" * 32,
                )
            )
        snapshot = self.store.snapshot("migration-1")
        target = SessionStore("instance-b")
        copied = target.load_snapshot(snapshot)

        self.assertEqual(copied, 20)
        self.assertEqual(self.store.fingerprint(), target.fingerprint())
        self.assertEqual(target.read("sess-7").generation, self.store.read("sess-7").generation)

    def test_operation_application_is_idempotent(self) -> None:
        record = SessionRecord(session_id="sess-1", identity_id="user-1")
        self.store.seed(record)
        _, operation = self.store.heartbeat("sess-1", now_ns=5)
        replica = SessionStore("instance-b")
        replica.load_snapshot(self.store.snapshot("m"))

        self.assertTrue(replica.apply_operation(operation))
        self.assertFalse(replica.apply_operation(operation))
        self.assertEqual(replica.read("sess-1").heartbeat_count, 1)

    def test_missing_session_raises(self) -> None:
        with self.assertRaises(KeyError):
            self.store.read("missing")
        with self.assertRaises(KeyError):
            self.store.heartbeat("missing")


if __name__ == "__main__":
    unittest.main()
