# WikiPulse

Real-time detection of breaking world events from Wikipedia's live edit stream.
NYU CS-GY 6513 Big Data, Fall 2026 final project.

Wikipedia edits flow through Kafka into a Spark Structured Streaming job that counts activity per
topic in sliding windows, scores spikes against baselines, and writes alerts to MongoDB for a
Streamlit dashboard. History is replayed through the same job to measure how well it works.

Read first: [`docs/PLAN.md`](docs/PLAN.md) (scope and phases), [`docs/CONTRACTS.md`](docs/CONTRACTS.md)
(data formats every component must follow), [`docs/TASKS.md`](docs/TASKS.md) (who builds what).

## Layout

| Directory | What it does |
|---|---|
| `ingest/` | Collectors: Wikipedia stream -> Kafka (`wikipedia.py`), Kafka -> Parquet archive (`archiver.py`) |
| `streaming/` | Spark job: windowed counts, spike scores, alerts to Kafka and MongoDB |
| `batch/` | History dumps -> Parquet, baselines (not built yet) |
| `eval/` | Replayer for backtests (`replay.py`); portal parser and metrics (not built yet) |
| `dashboard/` | Streamlit app reading alerts from MongoDB |
| `common/` | `TextEvent` schema, config loading, Kafka helper |
| `tests/` | Tests; they run on `tests/fixtures/` with no Kafka and no internet |

## Setup

Needs Docker, [uv](https://docs.astral.sh/uv/), and a JDK 17 or 21 for Spark.

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python -r requirements-dev.txt
cp .env.example .env            # then fill in WIKIPULSE_SALT and WIKIPULSE_CONTACT_EMAIL
git config core.hooksPath .githooks   # local checks: no secrets, no AI-tool files
```

`.env` is git-ignored. Wikimedia requires a real contact email in the User-Agent, so use your own.

## Run

```bash
docker compose up -d --build   # Kafka, MongoDB, collector, archiver, detector (data in ./data)
streamlit run dashboard/app.py # dashboard on http://localhost:8501
docker compose logs -f collector
docker compose down            # stop (data volumes are kept)
```

Kafka and MongoDB listen on `127.0.0.1` only and have no authentication. Do not publish them.

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 21)   # macOS; Spark needs JDK 17 or 21
python -m eval.replay --start 2026-11-01 --end 2026-11-08            # history -> events.replay
python -m streaming.detect --run-id my-run --events-topic events.replay --starting-offsets earliest
python -m dashboard.load_fixture                                     # sample alerts for the dashboard
```

## Develop

```bash
ruff check .
pytest -q
pytest tests/test_detect.py -k <name>   # a single test
```

- All settings (thresholds, windows, languages, topics, URLs) live in `config.yaml`.
- Follow `docs/CONTRACTS.md`; propose contract changes in the PR description and get them approved first.
- Pin every dependency version. Python 3.11, type hints, `ruff` for linting.
- Never commit secrets or `.env`.

## Contributing

Work on a branch and open a pull request into `main`. CI runs lint and tests on every PR, and
checks that no secrets or AI-tool files are committed. Merge once CI is green and a teammate has reviewed.
