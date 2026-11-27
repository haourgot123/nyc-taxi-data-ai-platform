"""Build the taxi zone centroid seed used by gold.dim_zone (run once, output is committed).

Usage (from the repo root):
    uvx --with geopandas python scripts/build_zone_centroids.py

Downloads the official TLC Taxi Zones shapefile, computes each zone's centroid in the
source projection (NY State Plane, feet) and converts it to WGS84 lat/lon for maps.
"""

import io
import urllib.request
import zipfile
from pathlib import Path
from tempfile import TemporaryDirectory

import geopandas as gpd

SHAPEFILE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip"
OUTPUT = (
    Path(__file__).resolve().parents[1]
    / "spark-jobs/src/lakehouse_jobs/seeds/taxi_zone_centroids.csv"
)


def main() -> None:
    req = urllib.request.Request(
        SHAPEFILE_URL, headers={"User-Agent": "nyc-taxi-platform"}
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        archive = zipfile.ZipFile(io.BytesIO(resp.read()))

    with TemporaryDirectory() as tmp:
        archive.extractall(tmp)
        shp = next(Path(tmp).rglob("*.shp"))
        zones = gpd.read_file(shp)

    # Centroids are computed in the projected CRS (meaningful distances), then reprojected
    centroids = zones.set_geometry(zones.geometry.centroid).to_crs(epsg=4326)
    out = (
        centroids.assign(
            lat=centroids.geometry.y.round(6), lon=centroids.geometry.x.round(6)
        )
        .rename(columns={"LocationID": "location_id"})[["location_id", "lat", "lon"]]
        # A few zones are split into several polygons: keep one centroid per id
        .drop_duplicates("location_id")
        .sort_values("location_id")
    )
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(OUTPUT, index=False)
    print(f"Wrote {len(out)} zones to {OUTPUT}")


if __name__ == "__main__":
    main()
