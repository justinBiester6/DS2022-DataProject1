# SWAPI Character ETL Pipeline

A containerized ETL pipeline that turns raw Star Wars API (SWAPI) data into two clean CSV tables:
one row per character, enriched with homeworld, species and film details, and one summary row per species.

![Architecture diagram](assets/architecture.svg)

## Purpose

SWAPI returns people, planets, species and films as separate JSON resources. Numbers are stored as
strings (`"1,358"`), missing values are written as `"unknown"` or `"n/a"`, and related records are
linked only by URL. This pipeline:

1. **Extracts** saved SWAPI JSON files from `data/`.
2. **Transforms** them:
   - **Validates** each person and rejects records with a blank name or a non-numeric/negative height or mass (for example `"tall"`).
   - **Converts types:** height and mass become numbers, thousands separators are stripped (`"1,358"` → `1358.0`), and `"unknown"`/`"n/a"` become blank values instead of rejections.
   - **Fills a default:** an empty species list defaults to Human (SWAPI's convention), with an override for R4-P17 (Droid).
   - **Joins** each person to their homeworld (name, climate, population), species (name, classification, average height) and films (count, first film by release date).
   - **Calculates new fields:** BMI (`mass / (height/100)^2`) and height difference from the species average.
   - **Summarizes** by species: character count, average height, mass, BMI and film count, and number of pilots. Averages skip missing values.
3. **Loads** both tables as CSV into `output/`, a folder mounted from the host, so the results remain after the container exits.
   If `MONGODB_URI` is set, it also loads them into MongoDB as the `characters` and `species_summary` collections.

Each run prints metrics: records read, rejected (with reasons), written, documents loaded to MongoDB, and elapsed time.

## Data source

- **SWAPI, the Star Wars API**, at <https://swapi.dev>. It is public and needs no API key or account.
- **The sample in `data/`** is a fixed snapshot of every record from `/api/people/` (82), `/api/planets/` (60), `/api/species/` (37) and `/api/films/` (6), saved on 2026-12-01. The pipeline and tests read only these saved files, so results are repeatable and no network access is needed.
- **Refreshing the snapshot** is optional. Run `python3 scripts/fetch_swapi.py`, which pages through the API and rewrites `data/`. If you do, `expected_output/` must be regenerated as well.

## Repository layout

```
├── Dockerfile
├── .github/workflows/publish.yml  # publishes the image to ghcr.io on version tags
├── pyproject.toml, uv.lock, .python-version   # dependencies (pymongo; pytest for tests)
├── .env.example               # MongoDB settings template (optional)
├── etl/pipeline.py            # extract(), transform(), summarize(), load(), load_to_mongodb(), run_pipeline()
├── data/                      # sample input: saved SWAPI JSON
├── expected_output/           # expected result of running the pipeline on data/
├── tests/test_pipeline.py     # automated tests
├── tests/fixtures/            # small hand-made inputs and their expected CSVs
├── scripts/fetch_swapi.py     # optional: download a fresh snapshot from swapi.dev
└── assets/architecture.svg    # architecture diagram
```

## Requirements and configuration

- Docker. Nothing else needs to be installed on the host.
- **No environment variables, API keys or `.env` file are required for the CSV run.**
- Optional MongoDB load, configured with environment variables. `.env.example` is the template:

  | Variable | Meaning | Default |
  |---|---|---|
  | `MONGODB_URI` | MongoDB connection string, e.g. from MongoDB Atlas. If unset, the database step is skipped. | unset |
  | `MONGODB_DB` | Database name | `swapi_etl` |
- Optional flags: `--data-dir` (default `data`) and `--output-dir` (default `output`).

## Build

From the repository root:

```bash
docker build -t swapi-etl .
```

## Run the pipeline

```bash
mkdir -p output
docker run --rm -v "$(pwd)/output:/app/output" swapi-etl
```

The repository already includes an empty `output/` folder. `mkdir -p` makes sure it exists. With
some Docker setups, such as Rancher Desktop on WSL, mounting a folder that doesn't exist yet
silently writes the results somewhere else instead of to your project.

On Windows PowerShell, use `-v "${PWD}/output:/app/output"`.

Expected console output:

```
Records read:       82
Records rejected:   0
Characters written: 82 -> output/characters.csv
Species written:    37 -> output/species_summary.csv
MongoDB load:       skipped (MONGODB_URI not set)
Elapsed time:       0.01s
```

To run on your own SWAPI JSON files instead of the built-in sample, mount them over `/app/data`:

```bash
docker run --rm -v "$(pwd)/data:/app/data:ro" -v "$(pwd)/output:/app/output" swapi-etl
```

## Load into MongoDB (optional)

1. Create a database. A free MongoDB Atlas cluster works. In Atlas, under **Network Access**, allow
   your IP address. Under **Database Access**, create a database user.
2. Copy the template and fill in your connection string. `.env` is ignored by git and by Docker, so
   the password never ends up in the repository or the image.
   ```bash
   cp .env.example .env
   ```
3. Run with the env file:
   ```bash
   mkdir -p output
   docker run --rm --env-file .env -v "$(pwd)/output:/app/output" swapi-etl
   ```

Expected extra line:

```
MongoDB load:       82 characters, 37 species_summary -> database 'swapi_etl'
```

Each run replaces both collections, so rerunning the pipeline does not create duplicates. Missing
values are stored as `null`. The CSV files are always written first. If the database can't be
reached, the run prints `MongoDB load failed: ...` and exits with status 1.

## Run without building (GitHub Container Registry)

A prebuilt image is published to GitHub Container Registry:

```bash
mkdir -p output
docker run --rm -v "$(pwd)/output:/app/output" ghcr.io/justinbiester6/swapi-etl:1.1.0
docker run --rm ghcr.io/justinbiester6/swapi-etl:1.1.0 pytest -v
```

To also load into MongoDB, add `--env-file .env` as in the section above.

The image includes the sample data, so you don't need to clone the repository. Package page:
<https://github.com/justinBiester6/DS2022-DataProject1/pkgs/container/swapi-etl>.

`.github/workflows/publish.yml` publishes a new version whenever a tag such as `v1.0.0` is pushed.
It builds the image, runs the tests, runs the pipeline and checks the output against `expected_output/`,
then pushes `ghcr.io/justinbiester6/swapi-etl:<version>` and `:latest`.

## Run the tests

```bash
docker run --rm swapi-etl pytest -v
```

The command prints `PASSED`/`FAILED` for each test and exits with a non-zero status if any test fails.

| Required case | Test(s) |
|---|---|
| Extraction | `test_extract_fixture_returns_expected_records_and_fields` |
| Transformation | `test_parse_number_converts_strings_and_strips_commas`, `test_transform_joins_and_calculates_expected_values`, `test_summarize_groups_by_species_and_skips_missing_values` |
| Invalid or missing data | `test_invalid_records_are_rejected_with_reason`, `test_unknown_values_become_blank_not_rejected`, `test_parse_number_rejects_non_numeric_and_negative_values` |
| Loading | `test_load_writes_expected_columns_and_values`, `test_load_to_mongodb_replaces_collections_with_rows`, `test_pipeline_skips_database_when_uri_not_set` |
| Complete pipeline | `test_pipeline_on_fixture_matches_expected_files`, `test_pipeline_on_sample_data_matches_expected_output` |

The MongoDB tests use an in-memory stand-in for the database, so no server is needed.
`test_pipeline_loads_into_real_mongodb` runs against a real server only when `MONGODB_TEST_URI` is set,
for example `docker run --rm -e MONGODB_TEST_URI="mongodb+srv://..." swapi-etl pytest -v`.
Otherwise it is reported as skipped.

The fixture in `tests/fixtures/` has 5 people:
- Luke has a blank species list and defaults to Human.
- Jabba has a mass of `"1,358"`.
- Yoda has an `"unknown"` mass and homeworld.
- One person has a height of `"tall"` and is rejected.
- One person has a blank name and is rejected.

## Output

Both files are written to `output/` on the host. Full expected copies are in `expected_output/`.

**`output/characters.csv`** has 82 rows and 17 columns:

| name | height_cm | mass_kg | bmi | homeworld | species | species_avg_height_cm | height_vs_species_avg_cm | film_count | first_film | starship_count |
|---|---|---|---|---|---|---|---|---|---|---|
| Luke Skywalker | 172.0 | 77.0 | 26.0 | Tatooine | Human | 180.0 | -8.0 | 4 | A New Hope | 2 |
| C-3PO | 167.0 | 75.0 | 26.9 | Tatooine | Droid | | | 6 | A New Hope | 0 |
| Jabba Desilijic Tiure | 175.0 | 1358.0 | 443.4 | Nal Hutta | Hutt | 300.0 | -125.0 | 3 | A New Hope | 0 |

Columns not shown above: `gender`, `birth_year`, `homeworld_climate`, `homeworld_population`, `species_classification` and `vehicle_count`.

**`output/species_summary.csv`** has 37 rows:

| species | character_count | avg_height_cm | avg_mass_kg | avg_bmi | avg_film_count | pilot_count |
|---|---|---|---|---|---|---|
| Human | 35 | 177.6 | 81.3 | 24.9 | 2.2 | 17 |
| Droid | 5 | 131.2 | 69.8 | 32.6 | 3.2 | 0 |
| Gungan | 3 | 208.7 | 74.0 | 16.8 | 1.3 | 0 |

Blank cells mean the source value was unknown.

## Known limitations

- Sly Moore has a blank species list but is an Umbaran, a species SWAPI has no record for, so she is counted as Human.
- For people who list more than one species, only the first is used.
- 29 of the 37 species have a single character, so their averages are that character's values.

## Credits and license

- **Data:** [SWAPI](https://swapi.dev), created by Paul Hallett. Star Wars and all related names are trademarks of Lucasfilm Ltd. This is a non-commercial educational project.
- **Tools:** [Python](https://www.python.org), [PyMongo](https://pymongo.readthedocs.io), [uv](https://github.com/astral-sh/uv), [pytest](https://pytest.org), [Docker](https://www.docker.com).
- **Code:** released under the MIT License. See [LICENSE](LICENSE).
