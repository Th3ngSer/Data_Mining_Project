import unittest

from scripts.run_anomaly_baseline import mean, population_stddev


class AnomalyBaselineTests(unittest.TestCase):
    def test_mean(self):
        self.assertEqual(mean([1.0, 3.0, 5.0]), 3.0)

    def test_population_stddev(self):
        self.assertAlmostEqual(population_stddev([1.0, 3.0, 5.0]), 1.632993161855452)

    def test_small_history_has_zero_stddev(self):
        self.assertEqual(population_stddev([1.0]), 0.0)


if __name__ == "__main__":
    unittest.main()
