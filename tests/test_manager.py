import threading
import time
import unittest

from deadlock_guard import DeadlockAbort, LockManager


class TestLockManager(unittest.TestCase):
    def setUp(self):
        self.m = LockManager()

    def test_acquire_release(self):
        self.m.acquire("t", "r")
        self.m.release("t", "r")
        self.m.acquire("t", "r")  # re-acquirable after release

    def test_release_without_holding_raises(self):
        with self.assertRaises(RuntimeError):
            self.m.release("t", "r")

    def test_contention_blocks_until_release(self):
        self.m.acquire("a", "r")
        acquired = []
        t = threading.Thread(target=lambda: (self.m.acquire("b", "r"), acquired.append(1)))
        t.start()
        time.sleep(0.05)
        self.assertEqual(acquired, [])
        self.m.release("a", "r")
        t.join(2)
        self.assertEqual(acquired, [1])

    def test_fifo_fairness(self):
        self.m.acquire("first", "r")
        order = []

        def queued(tid):
            self.m.acquire(tid, "r")
            order.append(tid)
            self.m.release(tid, "r")

        threads = [threading.Thread(target=queued, args=(f"w{i}",)) for i in range(5)]
        for t in threads:
            t.start()
            time.sleep(0.01)  # enforce queue order
        self.m.release("first", "r")
        for t in threads:
            t.join(2)
        self.assertEqual(order, [f"w{i}" for i in range(5)])

    def test_abort_only_victim_and_refuse_stale(self):
        self.m.acquire("A", "x")
        self.m.acquire("B", "y")
        errors = {}

        def wait_on(tid, res):
            try:
                self.m.acquire(tid, res)
            except DeadlockAbort as e:
                errors[tid] = e

        ta = threading.Thread(target=wait_on, args=("A", "y"))
        tb = threading.Thread(target=wait_on, args=("B", "x"))
        ta.start(); tb.start()
        time.sleep(0.1)
        cycle = self.m.find_cycle()
        self.assertEqual(set(cycle), {"A", "B"})
        with self.m.condition:
            self.assertFalse(self.m.abort_victim("ghost", ("ghost",)))
            self.assertTrue(self.m.abort_victim("B", tuple(cycle)))
        tb.join(2)
        self.assertEqual(list(errors), ["B"])
        self.m.release_all("A")
        self.m.release_all("B")
        ta.join(2)

    def test_release_all_rolls_back(self):
        self.m.acquire("t", "r1")
        self.m.acquire("t", "r2")
        self.m.release_all("t")
        self.m.acquire("u", "r1")
        self.m.acquire("u", "r2")


if __name__ == "__main__":
    unittest.main()
