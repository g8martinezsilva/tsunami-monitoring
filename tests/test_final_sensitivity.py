"""Variants of the relevance-level sensitivity analysis (src/sensitivity.py). Run with: python -m pytest"""

import unittest

from src.config import load_relevance_rules
from src.sensitivity import variants


class VariantTests(unittest.TestCase):
    def test_one_parameter_changes_at_a_time_and_the_baseline_is_untouched(self):
        rules = load_relevance_rules()
        rows = list(variants(rules))
        self.assertEqual([(p, v) for p, v, _ in rows], [
            ("baseline", "-"), ("magnitude bands", "-0.5"), ("magnitude bands", "+0.5"),
            ("shallow depth (km)", "50"), ("shallow depth (km)", "100"),
            ("history radius (km)", "200"), ("history radius (km)", "500")])
        self.assertIs(rows[0][2], rules)
        self.assertEqual(rows[2][2]["magnitude_points"], [[6.5, 1], [7.5, 2], [8.5, 3]])
        for _, _, variant in rows[1:]:
            changed = [key for key in rules if variant[key] != rules[key]]
            self.assertEqual(len(changed), 1)
            self.assertEqual(variant["min_magnitude"], rules["min_magnitude"])  # same catalog in every row
        self.assertEqual(rules["magnitude_points"], [[6.0, 1], [7.0, 2], [8.0, 3]])  # not modified in place


if __name__ == "__main__":
    unittest.main()
