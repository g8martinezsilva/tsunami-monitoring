"""Distance to coast (src/coastline.py). Pure tests run in the venv; the Spark one in the Airflow image."""

import json
import unittest
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory

from src.coastline import Coastline


def write_coast(folder, lines):
    path = Path(folder) / "coast.geojson"
    path.write_text(json.dumps({"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {}, "geometry": {"type": "MultiLineString", "coordinates": lines}}]}))
    return path


class CoastLineTests(unittest.TestCase):
    def test_committed_coastline_loads_and_measures_known_places(self):
        coast = Coastline()  # config/geographic_reference/ne_50m_coastline.geojson
        hilo, tohoku, open_pacific = coast.distance_km([19.72, 38.30, 0.0], [-155.08, 142.37, -150.0])
        self.assertLess(hilo, 10)
        self.assertTrue(40 < tohoku < 100)       # 2011 epicentre, about 70 km offshore
        self.assertTrue(500 < open_pacific < 900)  # nearest land: the Line Islands

    def test_great_circle_distance_to_the_nearest_vertex(self):
        with TemporaryDirectory() as tmp:
            coast = Coastline(write_coast(tmp, [[[140.0, 0.0], [140.0, 0.1]]]))
            near, far = coast.distance_km([0.05, 0.0], [140.0, 141.0])
        self.assertLess(near, 1.5)
        self.assertAlmostEqual(far, 111.2, delta=0.5)  # one degree of longitude at the equator


@unittest.skipUnless(find_spec("pyspark"), "Run with PySpark and Java in the Airflow image")
class SparkDistanceTests(unittest.TestCase):
    def test_column_is_added_and_empty_without_a_coastline(self):
        from src.coastline import with_distance_to_coast
        from src.spark_session import get_spark

        spark = get_spark("tsunami-coastline-tests")
        self.addCleanup(spark.stop)
        frame = spark.createDataFrame([("a", 0.0, 141.0), ("b", None, None)], "external_id STRING, latitude DOUBLE, longitude DOUBLE")
        with TemporaryDirectory() as tmp:
            rows = {r.external_id: r.distance_to_coast_km for r in
                    with_distance_to_coast(frame, write_coast(tmp, [[[140.0, 0.0], [140.0, 0.1]]])).collect()}
            missing = with_distance_to_coast(frame, Path(tmp) / "none.geojson").collect()
        self.assertAlmostEqual(rows["a"], 111.2, delta=0.5)
        self.assertIsNone(rows["b"])
        self.assertTrue(all(r.distance_to_coast_km is None for r in missing))


if __name__ == "__main__":
    unittest.main()
