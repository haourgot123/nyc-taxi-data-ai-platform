"""Build the taxi zone geo seeds used by gold.dim_zone (run once, outputs are committed).

Usage (from the repo root):
    uvx --with geopandas python scripts/build_zone_centroids.py

Downloads the official TLC Taxi Zones shapefile and writes, in WGS84 (lat/lon):
* taxi_zone_centroids.csv  : location_id, lat, lon (bubble / arc maps)
* taxi_zone_boundaries.csv : location_id, boundary (polygon maps), where `boundary` is a
  JSON array of [lon, lat] points, the format Superset's deck.gl Polygon chart expects.
"""

import io
import json
import urllib.request
import zipfile
from pathlib import Path
from tempfile import TemporaryDirectory

import geopandas as gpd

SHAPEFILE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip"
SEEDS = Path(__file__).resolve().parents[1] / "spark-jobs/src/lakehouse_jobs/seeds"
# Simplification tolerance in the source CRS (NY State Plane, feet): keeps the shapes
# recognisable on a city-wide map while making the seed ~10x smaller
SIMPLIFY_FEET = 60


def _load_zones() -> gpd.GeoDataFrame:
    req = urllib.request.Request(SHAPEFILE_URL, headers={"User-Agent": "nyc-taxi-platform"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        archive = zipfile.ZipFile(io.BytesIO(resp.read()))
    with TemporaryDirectory() as tmp:
        archive.extractall(tmp)
        zones = gpd.read_file(next(Path(tmp).rglob("*.shp")))
    # A few zones are stored as several records: merge them into one shape per id
    return zones.rename(columns={"LocationID": "location_id"}).dissolve(by="location_id")


def _outer_ring(geometry) -> list:
    """Exterior ring of the largest part (deck.gl Polygon takes one ring per row)."""
    largest = max(getattr(geometry, "geoms", [geometry]), key=lambda g: g.area)
    return [[round(x, 5), round(y, 5)] for x, y in largest.exterior.coords]


def main() -> None:
    zones = _load_zones()
    SEEDS.mkdir(parents=True, exist_ok=True)

    # Centroids are computed in the projected CRS (meaningful areas), then reprojected
    centroids = zones.geometry.centroid.to_crs(epsg=4326)
    centroid_df = (
        centroids.to_frame("geometry")
        .assign(lat=centroids.y.round(6), lon=centroids.x.round(6))
        .reset_index()[["location_id", "lat", "lon"]]
        .sort_values("location_id")
    )
    centroid_df.to_csv(SEEDS / "taxi_zone_centroids.csv", index=False)

    shapes = zones.geometry.simplify(SIMPLIFY_FEET, preserve_topology=True).to_crs(epsg=4326)
    boundary_df = (
        shapes.apply(lambda g: json.dumps(_outer_ring(g), separators=(",", ":")))
        .rename("boundary")
        .reset_index()
        .sort_values("location_id")
    )
    boundary_df.to_csv(SEEDS / "taxi_zone_boundaries.csv", index=False)
    print(f"Wrote {len(centroid_df)} centroids and {len(boundary_df)} boundaries to {SEEDS}")


if __name__ == "__main__":
    main()
