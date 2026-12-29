import unittest
from pathlib import Path


class DashboardSourceTests(unittest.TestCase):
    def test_dashboard_queries_gold_schema_only(self):
        app = (Path(__file__).parents[1] / "src" / "dashboard" / "app.py").read_text()
        forbidden = ("bronze.", "silver.")
        for token in forbidden:
            self.assertNotIn(token, app)

    def test_dashboard_defines_four_views(self):
        app = (Path(__file__).parents[1] / "src" / "dashboard" / "app.py").read_text()
        for view in ("Overview", "Nodes & Events", "Anomalies", "Pipeline Status"):
            self.assertIn(view, app)


if __name__ == "__main__":
    unittest.main()
