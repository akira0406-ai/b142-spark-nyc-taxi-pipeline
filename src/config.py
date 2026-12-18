from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data" / "raw"
CURATED_DIR = ROOT / "data" / "curated" / "yellow_taxi_trips"
RESULTS_DIR = ROOT / "results"
FIGURES_DIR = RESULTS_DIR / "figures"

MONTHS = ["2024-01", "2024-02", "2024-03"]
BASE = "https://d37ci6vzurychx.cloudfront.net"
TRIP_URLS = {m: f"{BASE}/trip-data/yellow_tripdata_{m}.parquet" for m in MONTHS}
ZONE_URL = f"{BASE}/misc/taxi_zone_lookup.csv"
DATASET_PAGE = "https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page"
