import unittest

from scripts.integration_check import run_checks


class IntegrationChecks(unittest.TestCase):
    def test_medallion_and_serving_reconciliation(self):
        results, failures = run_checks()
        self.assertEqual(failures, [])
        self.assertGreater(results["bronze"], 0)
        self.assertEqual(results["bronze"], results["silver"] + results["rejected"])
        self.assertEqual(results["hourly"], results["silver"])
        self.assertGreater(results["anomaly_features"], 0)
        self.assertEqual(results["anomaly_features"], results["anomaly_results"])


if __name__ == "__main__":
    unittest.main()
