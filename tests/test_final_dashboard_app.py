"""Single monitoring app (dashboard/app.py): both views in one layout without id clashes.
Run with the project venv: python -m unittest tests.test_final_dashboard_app
"""

import unittest
from collections import Counter
from importlib.util import find_spec


def component_ids(component):
    """Every id in a Dash layout tree."""
    found = []
    stack = [component]
    while stack:
        node = stack.pop()
        if isinstance(node, (list, tuple)):
            stack.extend(node)
            continue
        if getattr(node, "id", None) is not None:
            found.append(node.id)
        children = getattr(node, "children", None)
        if children is not None and not isinstance(children, str):
            stack.append(children)
    return found


@unittest.skipUnless(find_spec("dash"), "pip install -r requirements.txt")
class MonitoringAppTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from dashboard import app
        cls.module = app
        cls.layout = app.layout()  # reads the committed Gold sample on a fresh clone

    def test_both_views_are_tabs_of_one_page(self):
        ids = component_ids(self.layout)
        self.assertIn("view", ids)
        self.assertTrue({"message", "window", "bulletins"} <= set(ids))           # storytelling
        self.assertTrue({"kpis", "source-filter", "quality-summary"} <= set(ids))  # governance

    def test_no_id_is_used_twice(self):
        repeated = [i for i, n in Counter(component_ids(self.layout)).items() if n > 1]
        self.assertEqual(repeated, [])

    def test_every_output_has_one_callback(self):
        from dash._callback import GLOBAL_CALLBACK_LIST
        outputs = []
        for item in GLOBAL_CALLBACK_LIST:
            outputs += item["output"].strip(".").split("...") if item["output"].startswith("..") else [item["output"]]
        self.assertEqual([o for o, n in Counter(outputs).items() if n > 1], [])
        self.assertEqual(self.module.app.layout, self.module.layout)


if __name__ == "__main__":
    unittest.main()
