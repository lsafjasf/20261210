import unittest

from deadlock_guard import WaitForGraph


class TestWaitForGraph(unittest.TestCase):
    def test_empty_graph_has_no_cycle(self):
        self.assertIsNone(WaitForGraph().find_cycle())

    def test_chain_has_no_cycle(self):
        g = WaitForGraph()
        g.add_edge("a", "b")
        g.add_edge("b", "c")
        g.add_edge("c", "d")
        self.assertIsNone(g.find_cycle())

    def test_simple_cycle_detected(self):
        g = WaitForGraph()
        g.add_edge("a", "b")
        g.add_edge("b", "a")
        cycle = g.find_cycle()
        self.assertIsNotNone(cycle)
        self.assertEqual(set(cycle), {"a", "b"})

    def test_cycle_inside_larger_graph(self):
        g = WaitForGraph()
        g.add_edge("x", "a")
        g.add_edge("a", "b")
        g.add_edge("b", "c")
        g.add_edge("c", "a")
        g.add_edge("d", "e")
        cycle = g.find_cycle()
        self.assertEqual(set(cycle), {"a", "b", "c"})

    def test_removing_waiter_breaks_cycle(self):
        g = WaitForGraph()
        g.add_edge("a", "b")
        g.add_edge("b", "a")
        g.remove_waiter("a")
        self.assertIsNone(g.find_cycle())

    def test_self_edge_ignored(self):
        g = WaitForGraph()
        g.add_edge("a", "a")
        self.assertIsNone(g.find_cycle())


if __name__ == "__main__":
    unittest.main()
