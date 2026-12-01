# SWAPI ETL pipeline: one container runs extract, transform and load.
FROM python:3.13-slim

# uv installs the exact dependency versions pinned in uv.lock.
COPY --from=ghcr.io/astral-sh/uv:0.12.15 /uv /bin/uv

WORKDIR /app

# Install dependencies first so this layer is cached between code changes.
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-install-project

# Copy the pipeline, the sample data and the tests.
COPY etl/ etl/
COPY data/ data/
COPY tests/ tests/
COPY expected_output/ expected_output/

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1

# Output goes to /app/output; mount a host folder there to keep the results.
VOLUME ["/app/output"]

# Default command runs the full pipeline on the sample in /app/data.
CMD ["python", "-m", "etl.pipeline", "--data-dir", "data", "--output-dir", "output"]
