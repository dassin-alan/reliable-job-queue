import unittest
from types import SimpleNamespace

from examples.benchmark import measure


class BenchmarkTest(unittest.TestCase):
    def test_one_retry_has_one_completion_and_includes_backoff(self):
        data = measure(SimpleNamespace(jobs=2, workers=1, padding=4, fail_every=2))
        self.assertEqual((data["deliveries"], data["redeliveries"]), (3, 1))
        self.assertEqual(data["duplicate_completions"], 0)
        self.assertEqual(data["retried_jobs"], 1)
        self.assertEqual(data["terminal"]["succeeded"], 2)
        self.assertGreaterEqual(data["end_to_end_ms"]["p99"], 1000)
