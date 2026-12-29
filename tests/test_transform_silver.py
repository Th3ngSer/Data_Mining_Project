import unittest

from scripts.transform_silver import parse_bgl_row


class ParseBglRowTests(unittest.TestCase):
    def test_valid_non_alert_row(self):
        parsed = parse_bgl_row(
            "bgl",
            1,
            "- 1117838570 2005.06.03 R02-M1-N0-C:J12-U11 2005-06-03-15.42.50.363779 R02-M1-N0-C:J12-U11 RAS KERNEL INFO instruction cache parity error corrected",
            "batch-1",
        )
        self.assertTrue(parsed[0])
        self.assertEqual(parsed[2], "R02-M1-N0-C:J12-U11")
        self.assertEqual(parsed[3], "KERNEL")
        self.assertEqual(parsed[4], "INFO")
        self.assertFalse(parsed[7])
        self.assertIsNone(parsed[9])

    def test_valid_alert_row(self):
        parsed = parse_bgl_row(
            "bgl",
            2,
            "KERNDTLB 1117838570 2005.06.03 R02-M1-N0-C:J12-U11 2005-06-03-15.42.50.527847 R02-M1-N0-C:J12-U11 RAS KERNEL FATAL some alert message",
            "batch-1",
        )
        self.assertTrue(parsed[0])
        self.assertTrue(parsed[7])
        self.assertEqual(parsed[8], "KERNDTLB")
        self.assertEqual(parsed[4], "FATAL")

    def test_nine_field_row_is_quarantined(self):
        parsed = parse_bgl_row(
            "bgl",
            3,
            "- 1120866514 2005.07.08 R02-M1-N8-C:J13-U01 2005-07-08-16.48.34.004234 R02-M1-N8-C:J13-U01 RAS KERNEL FATAL",
            "batch-1",
        )
        self.assertFalse(parsed[0])
        self.assertEqual(parsed[9], "unexpected_field_count")

    def test_invalid_epoch_is_quarantined(self):
        parsed = parse_bgl_row(
            "bgl",
            4,
            "- invalid 2005.06.03 R02-M1-N0-C:J12-U11 2005-06-03-15.42.50 R02-M1-N0-C:J12-U11 RAS KERNEL INFO message",
            "batch-1",
        )
        self.assertFalse(parsed[0])
        self.assertEqual(parsed[9], "invalid_epoch")


if __name__ == "__main__":
    unittest.main()
