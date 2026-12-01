"""ETL pipeline for Star Wars character data from SWAPI (https://swapi.dev).

Extract:   read the saved SWAPI JSON files in data/ (see scripts/fetch_swapi.py).
Transform: validate and clean each person, join them to their homeworld,
           species and films, then summarize the joined rows by species.
Load:      write output/characters.csv (one row per character) and
           output/species_summary.csv (one row per species). If MONGODB_URI is
           set, also replace the `characters` and `species_summary` collections
           in MongoDB with the same rows.

Environment variables (all optional; see .env.example):
  MONGODB_URI  MongoDB connection string. If unset, the database load is skipped.
  MONGODB_DB   Database name (default: swapi_etl).

Run with: python -m etl.pipeline [--data-dir data] [--output-dir output]
"""
import argparse
import csv
import json
import os
import time
from pathlib import Path

RESOURCES = ["people", "planets", "species", "films"]

# SWAPI leaves `species` empty for most humans, so a blank list defaults to
# Human. SPECIES_OVERRIDES fixes known non-humans with a blank list.
# (Sly Moore is an Umbaran, which SWAPI has no record for, so she stays Human.)
DEFAULT_SPECIES = "Human"
SPECIES_OVERRIDES = {"R4-P17": "Droid"}
UNKNOWN_SPECIES = "Unknown"

# Text values SWAPI uses for "no data". These become blank cells, not rejections.
MISSING_TEXT = {"unknown", "n/a", "none", ""}

DEFAULT_DB_NAME = "swapi_etl"

CHARACTER_FIELDS = [
    "name",
    "gender",
    "birth_year",
    "height_cm",
    "mass_kg",
    "bmi",
    "homeworld",
    "homeworld_climate",
    "homeworld_population",
    "species",
    "species_classification",
    "species_avg_height_cm",
    "height_vs_species_avg_cm",
    "film_count",
    "first_film",
    "starship_count",
    "vehicle_count",
]

SUMMARY_FIELDS = [
    "species",
    "character_count",
    "avg_height_cm",
    "avg_mass_kg",
    "avg_bmi",
    "avg_film_count",
    "pilot_count",
]


# --------------------------------------------------------------------------- #
# Extract
# --------------------------------------------------------------------------- #
def extract(data_dir):
    """Load each SWAPI resource file into a dict of {resource: list of records}.

    Each file has the API's list shape: {"count": N, "results": [...]}.
    """
    data_dir = Path(data_dir)
    tables = {}
    for resource in RESOURCES:
        with open(data_dir / f"{resource}.json", encoding="utf-8") as f:
            tables[resource] = json.load(f)["results"]
    return tables


# --------------------------------------------------------------------------- #
# Transform helpers
# --------------------------------------------------------------------------- #
def is_missing(value):
    """True if value is None or a SWAPI missing marker such as "unknown"."""
    return value is None or str(value).strip().lower() in MISSING_TEXT


def parse_number(value):
    """Convert a SWAPI numeric string to a non-negative float.

    "1,358" -> 1358.0 (thousands separators are stripped).
    "unknown", "n/a", "" or None -> None (missing, kept as a blank).
    Anything else that is not a non-negative number raises ValueError.
    """
    if is_missing(value):
        return None
    number = float(str(value).strip().replace(",", ""))  # ValueError if not numeric
    if number < 0:
        raise ValueError(f"negative value: {value!r}")
    return number


def clean_text(value):
    """Return value stripped of whitespace, or None if it is a missing marker."""
    return None if is_missing(value) else str(value).strip()


def index_by_url(records):
    """Map each record's SWAPI URL to the record, for joins."""
    return {record["url"]: record for record in records}


def compute_bmi(height_cm, mass_kg):
    """Return BMI (kg / m^2) rounded to 1 decimal, or None if either input is missing."""
    if not height_cm or mass_kg is None:
        return None
    return round(mass_kg / (height_cm / 100) ** 2, 1)


def validate_person(person):
    """Return a rejection reason for an invalid person record, or None if it is valid.

    A record is rejected when it has no name, or when height or mass holds a
    value that is neither a number nor a missing marker (e.g. "tall", "-5").
    """
    if is_missing(person.get("name")):
        return "missing name"
    for field in ("height", "mass"):
        try:
            parse_number(person.get(field))
        except ValueError:
            return f"invalid {field}: {person.get(field)!r}"
    return None


def mean(values):
    """Average of the non-None values, rounded to 1 decimal; None if there are none."""
    present = [v for v in values if v is not None]
    if not present:
        return None
    return round(sum(present) / len(present), 1)


# --------------------------------------------------------------------------- #
# Transform
# --------------------------------------------------------------------------- #
def transform(tables):
    """Validate people, then join each valid person with planets, species and films.

    Returns (rows, rejected):
      rows     -- one dict per valid person with the fields in CHARACTER_FIELDS
      rejected -- list of (name, reason) for records that failed validation
    Missing values ("unknown", "n/a") become None rather than rejecting the person.
    """
    planets = index_by_url(tables["planets"])
    species = index_by_url(tables["species"])
    films = index_by_url(tables["films"])
    species_by_name = {s["name"]: s for s in tables["species"]}

    rows, rejected = [], []
    for person in tables["people"]:
        reason = validate_person(person)
        if reason:
            rejected.append((person.get("name"), reason))
            continue

        height = parse_number(person["height"])
        mass = parse_number(person["mass"])
        homeworld = planets.get(person.get("homeworld"), {})

        if person.get("species"):
            sp = species.get(person["species"][0], {})
        else:
            fallback = SPECIES_OVERRIDES.get(person["name"], DEFAULT_SPECIES)
            sp = species_by_name.get(fallback, {})
        species_avg = parse_number(sp.get("average_height"))

        person_films = [films[url] for url in person.get("films", []) if url in films]
        first_film = min(person_films, key=lambda f: f["release_date"], default=None)

        rows.append(
            {
                "name": person["name"].strip(),
                "gender": clean_text(person.get("gender")),
                "birth_year": clean_text(person.get("birth_year")),
                "height_cm": height,
                "mass_kg": mass,
                "bmi": compute_bmi(height, mass),
                "homeworld": clean_text(homeworld.get("name")),
                "homeworld_climate": clean_text(homeworld.get("climate")),
                "homeworld_population": parse_number(homeworld.get("population")),
                "species": sp.get("name", UNKNOWN_SPECIES),
                "species_classification": clean_text(sp.get("classification")),
                "species_avg_height_cm": species_avg,
                "height_vs_species_avg_cm": (
                    round(height - species_avg, 1)
                    if height is not None and species_avg is not None
                    else None
                ),
                "film_count": len(person_films),
                "first_film": first_film["title"] if first_film else None,
                "starship_count": len(person.get("starships", [])),
                "vehicle_count": len(person.get("vehicles", [])),
            }
        )
    return rows, rejected


def summarize(rows):
    """Aggregate joined character rows into one row per species.

    Averages skip missing values, so a species with no known masses gets a
    blank avg_mass_kg instead of 0. A pilot is anyone with at least one
    starship or vehicle. Rows are sorted by character_count (descending),
    then species name.
    """
    groups = {}
    for row in rows:
        groups.setdefault(row["species"], []).append(row)

    summary = [
        {
            "species": name,
            "character_count": len(members),
            "avg_height_cm": mean(m["height_cm"] for m in members),
            "avg_mass_kg": mean(m["mass_kg"] for m in members),
            "avg_bmi": mean(m["bmi"] for m in members),
            "avg_film_count": mean(m["film_count"] for m in members),
            "pilot_count": sum(
                1 for m in members if m["starship_count"] or m["vehicle_count"]
            ),
        }
        for name, members in groups.items()
    ]
    summary.sort(key=lambda r: (-r["character_count"], r["species"]))
    return summary


# --------------------------------------------------------------------------- #
# Load
# --------------------------------------------------------------------------- #
def load(rows, output_dir, filename, fieldnames):
    """Write rows to output_dir/filename as CSV and return the file path.

    None values are written as empty cells.
    """
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    path = output_dir / filename
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return path


def load_to_mongodb(collections, db):
    """Replace each MongoDB collection with the given rows and return {name: count}.

    collections -- {collection name: list of row dicts}
    db          -- a pymongo Database (or any object whose db[name] has
                   delete_many and insert_many)
    Existing documents are deleted first, so rerunning the pipeline does not
    create duplicates. Rows are copied so pymongo's added _id does not leak
    into the caller's data.
    """
    written = {}
    for name, rows in collections.items():
        collection = db[name]
        collection.delete_many({})
        if rows:
            collection.insert_many([dict(row) for row in rows])
        written[name] = len(rows)
    return written


def connect_mongodb(uri, db_name):
    """Open a MongoDB connection and return (client, database).

    Fails fast (10 s) with a clear error if the server cannot be reached.
    """
    from pymongo import MongoClient  # imported here so CSV-only runs never need it

    client = MongoClient(uri, serverSelectionTimeoutMS=10_000)
    client.admin.command("ping")
    return client, client[db_name]


# --------------------------------------------------------------------------- #
# Pipeline
# --------------------------------------------------------------------------- #
def run_pipeline(data_dir, output_dir, mongodb_uri=None, mongodb_db=DEFAULT_DB_NAME):
    """Run extract -> transform -> summarize -> load and return run metrics.

    The CSV files are always written. The MongoDB load runs only when
    mongodb_uri is given; its document counts are returned as "db_written"
    (None when skipped).
    """
    start = time.perf_counter()
    tables = extract(data_dir)
    rows, rejected = transform(tables)
    summary = summarize(rows)
    characters_path = load(rows, output_dir, "characters.csv", CHARACTER_FIELDS)
    summary_path = load(summary, output_dir, "species_summary.csv", SUMMARY_FIELDS)

    db_written = None
    if mongodb_uri:
        client, db = connect_mongodb(mongodb_uri, mongodb_db)
        try:
            db_written = load_to_mongodb(
                {"characters": rows, "species_summary": summary}, db
            )
        finally:
            client.close()

    return {
        "records_read": len(tables["people"]),
        "records_rejected": len(rejected),
        "rejections": rejected,
        "characters_written": len(rows),
        "species_written": len(summary),
        "characters_path": str(characters_path),
        "summary_path": str(summary_path),
        "db_name": mongodb_db,
        "db_written": db_written,
        "elapsed_seconds": round(time.perf_counter() - start, 3),
    }


def main():
    parser = argparse.ArgumentParser(description="Run the SWAPI ETL pipeline.")
    parser.add_argument("--data-dir", default="data", help="folder with SWAPI JSON files")
    parser.add_argument("--output-dir", default="output", help="folder for CSV output")
    args = parser.parse_args()

    try:
        metrics = run_pipeline(
            args.data_dir,
            args.output_dir,
            mongodb_uri=os.environ.get("MONGODB_URI"),
            mongodb_db=os.environ.get("MONGODB_DB") or DEFAULT_DB_NAME,
        )
    except Exception as exc:
        if type(exc).__module__.startswith(("pymongo", "bson")):
            # CSVs are already written at this point; only the database step failed.
            raise SystemExit(f"MongoDB load failed: {exc}") from exc
        raise
    print(f"Records read:       {metrics['records_read']}")
    print(f"Records rejected:   {metrics['records_rejected']}")
    for name, reason in metrics["rejections"]:
        print(f"  - {name!r}: {reason}")
    print(f"Characters written: {metrics['characters_written']} -> {metrics['characters_path']}")
    print(f"Species written:    {metrics['species_written']} -> {metrics['summary_path']}")
    if metrics["db_written"] is None:
        print("MongoDB load:       skipped (MONGODB_URI not set)")
    else:
        counts = ", ".join(f"{n} {name}" for name, n in metrics["db_written"].items())
        print(f"MongoDB load:       {counts} -> database {metrics['db_name']!r}")
    print(f"Elapsed time:       {metrics['elapsed_seconds']}s")


if __name__ == "__main__":
    main()
