"""Structured logging (src/log_setup.py). Run with: python -m pytest tests/test_final_logging.py"""

import io
import json
import logging
import unittest
from unittest import mock

from src.log_setup import JsonFormatter, configure


class JsonLoggingTests(unittest.TestCase):
    def capture(self, **env):
        stream = io.StringIO()
        with mock.patch.dict("os.environ", env), mock.patch("sys.stderr", stream):
            configure()
            logging.getLogger("src.load").info("usgs_realtime: run %s", 42,
                                               extra={"source": "usgs_realtime", "run_id": 42, "new": 3})
        self.addCleanup(logging.basicConfig, force=True)
        return stream.getvalue().strip()

    def test_one_json_object_per_line_with_the_extra_fields(self):
        entry = json.loads(self.capture(LOG_FORMAT="json"))
        self.assertEqual((entry["level"], entry["logger"], entry["message"]), ("INFO", "src.load", "usgs_realtime: run 42"))
        self.assertEqual((entry["source"], entry["run_id"], entry["new"]), ("usgs_realtime", 42, 3))
        self.assertTrue(entry["time"].endswith("Z"))

    def test_text_format_on_request(self):
        self.assertEqual(self.capture(LOG_FORMAT="text"), "INFO src.load: usgs_realtime: run 42")

    def test_exceptions_are_kept(self):
        try:
            raise ValueError("feed down")
        except ValueError:
            record = logging.getLogger("x").makeRecord("x", logging.ERROR, __file__, 1, "failed", (), __import__("sys").exc_info())
        self.assertIn("ValueError: feed down", json.loads(JsonFormatter().format(record))["exception"])


if __name__ == "__main__":
    unittest.main()
