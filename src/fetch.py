import hashlib
import shutil
import urllib.request
from pathlib import Path

from src.certificates import https_context
from src.config import DATA_DIR, TRIP_URLS, ZONE_URL


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download(url: str, dest: Path) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0:
        print(f"Already downloaded: {dest.name}")
        return dest
    request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    print(f"Downloading {url}")
    with urllib.request.urlopen(request, context=https_context()) as response, dest.open("wb") as out:
        shutil.copyfileobj(response, out)
    print(f"Saved {dest} ({dest.stat().st_size / 1e6:.1f} MB) sha256={sha256(dest)}")
    return dest


def fetch_all() -> dict:
    files = {}
    for month, url in TRIP_URLS.items():
        files[month] = download(url, DATA_DIR / f"yellow_tripdata_{month}.parquet")
    files["zones"] = download(ZONE_URL, DATA_DIR / "taxi_zone_lookup.csv")
    return files
