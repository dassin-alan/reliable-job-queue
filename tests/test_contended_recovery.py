import unittest

from examples.contended_recovery import measure


class Delivery(unittest.TestCase):
    def test_competing_connections(self):
        result = measure(16, 3)
        self.assertEqual(sum(result["worker_counts"]), 16)
        self.assertEqual(result["recovered"], 1)
        self.assertLessEqual(result["p50_ms"], result["p95_ms"])
