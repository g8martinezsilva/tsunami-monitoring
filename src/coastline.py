"""Distance from an earthquake to the nearest coastline (final project).

The coastline is the Natural Earth 1:10m coastline (public domain), the scale that keeps the small Pacific
islands (1:50m drops many of them and overstates mid-ocean distances). It was downloaded on 2026-11-30 from
https://github.com/nvkelso/natural-earth-vector (geojson/ne_10m_coastline.geojson, 10 MB) and clipped by
clip_coastline() to the FDSN query rectangle plus a CLIP_MARGIN_DEG margin, so coasts just outside the
Pacific (western Sumatra, the Caribbean side of Central America) still count. The clip is committed as
config/geographic_reference/pacific_coastline_ne10m.geojson, so a fresh clone needs no download:

    python -m src.coastline ne_10m_coastline.geojson     # only to rebuild the clip

Distances are great-circle distances (km) to the nearest coastline vertex after densifying the lines to
VERTEX_SPACING_DEG; at this scale they are accurate to a few km. They are not signed: an inland
earthquake also gets its distance to the coast. Without the coastline file the column stays empty and
Gold still runs.
"""

import json
import logging
import os
from pathlib import Path

import numpy as np

log = logging.getLogger(__name__)

PROJECT_DIR = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parents[1]))
COASTLINE = PROJECT_DIR / "config" / "geographic_reference" / "pacific_coastline_ne10m.geojson"
CLIP_MARGIN_DEG = 15
VERTEX_SPACING_DEG = 0.02  # about 2 km between vertices when measuring distances
EARTH_RADIUS_KM = 6371.0088


def _lines(data):
    """Coordinate lists of every LineString and MultiLineString feature."""
    for feature in data["features"]:
        geometry = feature["geometry"]
        parts = [geometry["coordinates"]] if geometry["type"] == "LineString" else geometry["coordinates"]
        yield from (line for line in parts if len({tuple(xy[:2]) for xy in line}) > 1)


def clip_coastline(source, output=COASTLINE, margin=CLIP_MARGIN_DEG):
    """Keep the coastline inside the FDSN query rectangle (config/sources.yaml) plus a margin."""
    from shapely import LineString, MultiLineString, clip_by_rect

    from src.config import load_sources

    area = load_sources()["usgs_fdsn"]["query"]
    south, north = area["minlatitude"] - margin, area["maxlatitude"] + margin
    west, east = area["minlongitude"] - margin, area["maxlongitude"] + margin  # 100..300 crosses 180
    boxes = [(west, south, min(east, 180), north)]
    if east > 180:
        boxes.append((-180, south, east - 360, north))
    lines = MultiLineString([LineString([xy[:2] for xy in line]) for line in _lines(json.loads(Path(source).read_text()))])
    parts = []
    for box in boxes:
        clipped = clip_by_rect(lines, *box)
        parts += [[[round(x, 4), round(y, 4)] for x, y in part.coords] for part in getattr(clipped, "geoms", [clipped])
                  if not part.is_empty and part.length > 0]
    Path(output).write_text(json.dumps({"type": "FeatureCollection", "features": [{
        "type": "Feature", "geometry": {"type": "MultiLineString", "coordinates": parts},
        "properties": {"source": "Natural Earth 1:10m coastline (public domain), naturalearthdata.com",
                       "clipped_by": "src/coastline.py", "box": boxes}}]}, separators=(",", ":")))
    log.info("coastline clip written to %s", output, extra={"event": "coastline_clipped", "lines": len(parts)})
    return output


class Coastline:
    """Densified coastline vertices as unit vectors, for great-circle nearest-vertex distances."""

    def __init__(self, path=COASTLINE):
        from shapely import MultiLineString, get_coordinates, segmentize

        data = json.loads(Path(path).read_text())
        lines = MultiLineString([[xy[:2] for xy in line] for line in _lines(data)])
        lon, lat = np.radians(get_coordinates(segmentize(lines, VERTEX_SPACING_DEG))).T
        self.vectors = np.column_stack([np.cos(lat) * np.cos(lon), np.cos(lat) * np.sin(lon), np.sin(lat)])

    def distance_km(self, latitudes, longitudes, chunk=32):
        lat, lon = np.radians(np.asarray(latitudes, float)), np.radians(np.asarray(longitudes, float))
        points = np.column_stack([np.cos(lat) * np.cos(lon), np.cos(lat) * np.sin(lon), np.sin(lat)])
        nearest = np.empty(len(points))
        for start in range(0, len(points), chunk):  # chunks keep memory at a few MB
            nearest[start:start + chunk] = (points[start:start + chunk] @ self.vectors.T).max(axis=1)
        return np.round(np.arccos(np.clip(nearest, -1, 1)) * EARTH_RADIUS_KM, 1)


def with_distance_to_coast(frame, path=COASTLINE):
    """Add distance_to_coast_km to a Spark DataFrame with latitude and longitude (empty without the file)."""
    from pyspark.sql import functions as F

    if not Path(path).exists():
        log.warning("no coastline at %s: distance_to_coast_km left empty", path)
        return frame.withColumn("distance_to_coast_km", F.lit(None).cast("double"))
    places = (frame.select("latitude", "longitude").where(F.col("latitude").isNotNull() & F.col("longitude").isNotNull())
              .distinct().toPandas())
    if places.empty:
        return frame.withColumn("distance_to_coast_km", F.lit(None).cast("double"))
    places["distance_to_coast_km"] = Coastline(path).distance_km(places["latitude"], places["longitude"])
    distances = frame.sparkSession.createDataFrame(
        places.astype({"latitude": float, "longitude": float, "distance_to_coast_km": float}))
    return frame.join(F.broadcast(distances), ["latitude", "longitude"], "left")


if __name__ == "__main__":
    import sys

    from src.log_setup import configure

    configure()
    clip_coastline(sys.argv[1])
