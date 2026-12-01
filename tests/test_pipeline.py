"""Automated tests for the SWAPI ETL pipeline.

Every test uses fixed inputs: the hand-made fixture files in tests/fixtures/
(5 people, 3 planets, 3 species, 2 films) or the committed sample in data/.
No test calls the live API.

Fixture people and what the pipeline should do with them:
  Luke Skywalker -- blank species list -> defaults to Human; pilots 1 starship
  Jabba          -- mass "1,358" -> 1358.0 (comma stripped)
  Yoda           -- mass "unknown" and homeworld "unknown" -> kept, values blank
  Bad Height     -- height "tall" -> rejected
  ""             -- blank name -> rejected
"""
import csv
import os
from pathlib import Path

import pytest

from etl.pipeline import (
    CHARACTER_FIELDS,
    extract,
    load,
    load_to_mongodb,
    parse_number,
    run_pipeline,
    summarize,
    transform,
)

TESTS_DIR = Path(__file__).parent
FIXTURES = TESTS_DIR / "fixtures"
REPO_ROOT = TESTS_DIR.parent


def read_csv(path):
    """Return the rows of a CSV file as a list of dicts (all values are strings)."""
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def rows_by_name(rows):
    return {row["name"]: row for row in rows}


# 1. Extraction ------------------------------------------------------------- #
def test_extract_fixture_returns_expected_records_and_fields():
    """Fixture files -> 5 people, 3 planets, 3 species, 2 films, with join fields present."""
    tables = extract(FIXTURES)

    assert {name: len(records) for name, records in tables.items()} == {
        "people": 5,
        "planets": 3,
        "species": 3,
        "films": 2,
    }
    luke = tables["people"][0]
    assert luke["name"] == "Luke Skywalker"
    assert luke["height"] == "172"  # still the raw string; transform converts it
    for field in ("name", "height", "mass", "homeworld", "species", "films", "url"):
        assert field in luke


# 2. Transformation --------------------------------------------------------- #
def test_parse_number_converts_strings_and_strips_commas():
    """"172" -> 172.0 and "1,358" -> 1358.0."""
    assert parse_number("172") == 172.0
    assert parse_number("1,358") == 1358.0


def test_transform_joins_and_calculates_expected_values():
    """Joins planet/species/films and computes BMI and height vs. species average."""
    rows, _ = transform(extract(FIXTURES))
    by_name = rows_by_name(rows)

    luke = by_name["Luke Skywalker"]
    assert luke["species"] == "Human"  # blank species list -> default
    assert luke["homeworld"] == "Tatooine"
    assert luke["bmi"] == 26.0  # 77 / 1.72^2
    assert luke["height_vs_species_avg_cm"] == -8.0  # 172 - 180
    assert luke["film_count"] == 2
    assert luke["first_film"] == "A New Hope"  # earliest release date, not list order
    assert luke["starship_count"] == 1

    jabba = by_name["Jabba Desilijic Tiure"]
    assert jabba["mass_kg"] == 1358.0
    assert jabba["bmi"] == 443.4  # 1358 / 1.75^2
    assert jabba["species"] == "Hutt"


def test_summarize_groups_by_species_and_skips_missing_values():
    """One row per species, sorted; Yoda's unknown mass gives a blank average, not 0."""
    rows, _ = transform(extract(FIXTURES))
    summary = summarize(rows)

    assert [r["species"] for r in summary] == ["Human", "Hutt", "Yoda's species"]
    human = summary[0]
    assert human["character_count"] == 1
    assert human["avg_height_cm"] == 172.0
    assert human["pilot_count"] == 1
    assert summary[2]["avg_mass_kg"] is None


# 3. Invalid or missing data ------------------------------------------------ #
def test_invalid_records_are_rejected_with_reason():
    """Height "tall" and a blank name are rejected; the other 3 people are kept."""
    rows, rejected = transform(extract(FIXTURES))

    assert len(rows) == 3
    assert rejected == [
        ("Bad Height", "invalid height: 'tall'"),
        ("", "missing name"),
    ]


def test_unknown_values_become_blank_not_rejected():
    """Yoda's mass "unknown" and homeworld "unknown" -> None, and Yoda is still kept."""
    rows, _ = transform(extract(FIXTURES))
    yoda = rows_by_name(rows)["Yoda"]

    assert yoda["mass_kg"] is None
    assert yoda["bmi"] is None
    assert yoda["homeworld"] is None
    assert yoda["homeworld_population"] is None
    assert parse_number("unknown") is None
    assert parse_number("n/a") is None


def test_parse_number_rejects_non_numeric_and_negative_values():
    """"tall" and "-5" raise ValueError instead of being silently dropped."""
    with pytest.raises(ValueError):
        parse_number("tall")
    with pytest.raises(ValueError):
        parse_number("-5")


# 4. Loading ---------------------------------------------------------------- #
def test_load_writes_expected_columns_and_values(tmp_path):
    """A transformed row saved to CSV has the expected header and values; None -> ""."""
    rows, _ = transform(extract(FIXTURES))
    path = load(rows, tmp_path, "characters.csv", CHARACTER_FIELDS)

    saved = read_csv(path)
    assert path == tmp_path / "characters.csv"
    assert list(saved[0].keys()) == CHARACTER_FIELDS
    assert len(saved) == 3
    yoda = rows_by_name(saved)["Yoda"]
    assert yoda["height_cm"] == "66.0"
    assert yoda["mass_kg"] == ""


class FakeCollection:
    """Stands in for a pymongo collection: records documents in a list."""

    def __init__(self, docs=None):
        self.docs = list(docs or [])

    def delete_many(self, query):
        assert query == {}
        self.docs.clear()

    def insert_many(self, docs):
        self.docs.extend(docs)


class FakeDatabase(dict):
    """Stands in for a pymongo database: db[name] returns a FakeCollection."""

    def __missing__(self, name):
        self[name] = FakeCollection()
        return self[name]


def test_load_to_mongodb_replaces_collections_with_rows():
    """Fixture rows -> 3 character docs and 3 species docs; old docs are replaced, not appended."""
    rows, _ = transform(extract(FIXTURES))
    summary = summarize(rows)
    db = FakeDatabase(characters=FakeCollection([{"name": "stale"}]))

    written = load_to_mongodb({"characters": rows, "species_summary": summary}, db)

    assert written == {"characters": 3, "species_summary": 3}
    assert [d["name"] for d in db["characters"].docs] == [
        "Luke Skywalker",
        "Jabba Desilijic Tiure",
        "Yoda",
    ]
    assert db["characters"].docs[0]["bmi"] == 26.0
    assert db["characters"].docs[2]["mass_kg"] is None  # stored as null, not ""
    assert db["species_summary"].docs[0]["species"] == "Human"
    assert "_id" not in rows[0]  # caller's rows are not modified


def test_pipeline_skips_database_when_uri_not_set(tmp_path):
    """No MongoDB URI -> CSVs are still written and db_written is None."""
    metrics = run_pipeline(FIXTURES, tmp_path, mongodb_uri=None)

    assert metrics["db_written"] is None
    assert (tmp_path / "characters.csv").exists()


@pytest.mark.skipif(
    not os.environ.get("MONGODB_TEST_URI"),
    reason="set MONGODB_TEST_URI to run against a real MongoDB server",
)
def test_pipeline_loads_into_real_mongodb(tmp_path):
    """Optional: fixture data -> real MongoDB collections hold the expected documents."""
    from pymongo import MongoClient

    uri, db_name = os.environ["MONGODB_TEST_URI"], "swapi_etl_test"
    metrics = run_pipeline(FIXTURES, tmp_path, mongodb_uri=uri, mongodb_db=db_name)
    run_pipeline(FIXTURES, tmp_path, mongodb_uri=uri, mongodb_db=db_name)  # rerun: no duplicates

    client = MongoClient(uri)
    try:
        db = client[db_name]
        assert metrics["db_written"] == {"characters": 3, "species_summary": 3}
        assert db["characters"].count_documents({}) == 3
        yoda = db["characters"].find_one({"name": "Yoda"}, {"_id": 0})
        assert yoda["height_cm"] == 66.0
        assert yoda["mass_kg"] is None
    finally:
        client.drop_database(db_name)
        client.close()


# 5. Complete pipeline ------------------------------------------------------ #
def test_pipeline_on_fixture_matches_expected_files(tmp_path):
    """Fixture data -> both output CSVs equal the hand-written expected files."""
    metrics = run_pipeline(FIXTURES, tmp_path)

    assert metrics["records_read"] == 5
    assert metrics["records_rejected"] == 2
    assert metrics["characters_written"] == 3
    assert read_csv(tmp_path / "characters.csv") == read_csv(
        FIXTURES / "expected_characters.csv"
    )
    assert read_csv(tmp_path / "species_summary.csv") == read_csv(
        FIXTURES / "expected_species_summary.csv"
    )


def test_pipeline_on_sample_data_matches_expected_output(tmp_path):
    """The committed 82-person sample in data/ reproduces expected_output/ exactly."""
    metrics = run_pipeline(REPO_ROOT / "data", tmp_path)

    assert metrics["records_read"] == 82
    assert metrics["records_rejected"] == 0
    assert metrics["species_written"] == 37
    for filename in ("characters.csv", "species_summary.csv"):
        assert read_csv(tmp_path / filename) == read_csv(
            REPO_ROOT / "expected_output" / filename
        )
