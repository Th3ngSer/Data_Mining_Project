import unittest


class GoldRuleTests(unittest.TestCase):
    def test_error_severity_set_is_explicit(self):
        error_severity = {"ERROR", "FATAL", "SEVERE", "FAILURE"}
        self.assertIn("FATAL", error_severity)
        self.assertNotIn("INFO", error_severity)

    def test_hourly_denominator_zero_rule(self):
        log_count = 0
        alert_count = 0
        alert_rate = None if log_count == 0 else alert_count / log_count
        self.assertIsNone(alert_rate)


if __name__ == "__main__":
    unittest.main()
