import unittest

from report import worst_delivery


class WorstDeliveryTest(unittest.TestCase):
    def test_defects_from_different_runs_are_not_hidden(self):
        def run(missing, duplicates, reordered, failed):
            return {"consumer": [{"missing": missing, "duplicates": duplicates,
                                  "reordered": reordered}], "failed": failed}

        cell = worst_delivery([run(4, 0, 0, 0), run(0, 0, 8, 2)])
        self.assertIn("4 missing", cell)
        self.assertIn("8 out of order", cell)
        self.assertIn("2 publishes failed", cell)


if __name__ == "__main__":
    unittest.main()
