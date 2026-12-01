"""Download all SWAPI records for the given resources and save them as JSON in data/.

Run this once to create or refresh the committed sample. The pipeline and tests
read the saved files, not the live API.

Usage: python scripts/fetch_swapi.py [resource ...]   (default: people planets species films)
"""
import json
import sys
import urllib.request
from pathlib import Path

BASE_URL = "https://swapi.dev/api"


def fetch_all(resource):
    """Follow SWAPI pagination and return every record for one resource."""
    records, url = [], f"{BASE_URL}/{resource}/"
    while url:
        with urllib.request.urlopen(url, timeout=15) as resp:
            page = json.load(resp)
        records.extend(page["results"])
        url = page["next"]
    return records


if __name__ == "__main__":
    out_dir = Path("data")
    out_dir.mkdir(exist_ok=True)
    for resource in sys.argv[1:] or ["people", "planets", "species", "films"]:
        records = fetch_all(resource)
        path = out_dir / f"{resource}.json"
        path.write_text(json.dumps({"count": len(records), "results": records}, indent=2))
        print(f"Saved {len(records)} {resource} to {path}")
