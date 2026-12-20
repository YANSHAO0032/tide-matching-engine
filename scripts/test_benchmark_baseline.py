"""性能统计的边界与采样协议回归。"""

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from run_benchmark_baseline import digest, median_rate, parse_samples, regression, source_digest, summarize


class SamplingTests(unittest.TestCase):
    def test_source_fingerprint_accepts_checkout_line_endings(self):
        with TemporaryDirectory() as directory:
            source = Path(directory) / "workload.rs"
            source.write_bytes(b"fn sample() {}\n")
            original = digest(source)
            self.assertEqual(source_digest(source), original)
            source.write_bytes(b"fn sample() {}\r\n")
            self.assertEqual(source_digest(source), original)
            self.assertNotEqual(digest(source), original)
            source.write_bytes(b"fn changed() {}\r\n")
            self.assertNotEqual(source_digest(source), original)

    def test_percentile_uses_nearest_rank_and_keeps_batch_unit(self):
        samples = [(n, 4) for n in range(1, 101)]
        result = summarize(samples)
        self.assertEqual([result[k] for k in ("p50_ns", "p95_ns", "p99_ns")], [50, 95, 99])
        self.assertAlmostEqual(result["units_per_second"], 400_000_000_000 / 5050)

    def test_rejects_missing_zero_or_inconsistent_samples(self):
        for data in ("3,1\n", "0,1\n3,1", "3,0\n3,0", "3,1\n3,2", "bad\n3,1"):
            with self.subTest(data=data), self.assertRaises(ValueError):
                parse_samples(data, 2)

    def test_strict_ten_percent_threshold(self):
        self.assertFalse(regression(100, 90))
        self.assertTrue(regression(100, 89.999))
        before = median_rate([summarize([(90009, 1)])])
        after = median_rate([summarize([(100010, 1)])])
        self.assertFalse(regression(before, after))
        self.assertTrue(regression(before, median_rate([summarize([(100011, 1)])])))


if __name__ == "__main__":
    unittest.main()
