# Tasks

Each task is self-contained and has a "done" check. Build against the fixtures in `tests/fixtures/`
and the formats in `docs/CONTRACTS.md`, not against the live system. Open a pull request; Tanish reviews and merges.

## T0. Backbone (owner: Tanish)
Collector, archiver, Docker setup, streaming detection job, MongoDB sink, replayer, integration.
Done when: live Wikipedia events produce alerts in MongoDB within 20 minutes of `docker compose up`.

## T1. Current Events portal parser (owner: ____)
- Input: a date range. Fetch each day's `Portal:Current_events/<YYYY> <Month> <D>` page as wikitext through the MediaWiki API.
- Output: `ground_truth/` Parquet (see CONTRACTS.md): one row per linked article per day.
- Ignore links to dates, years and countries used only as context; keep a short list of excluded patterns in config.
- Done when: `pytest tests/test_portal.py` passes on two saved fixture pages, and a 30-day run finishes with a row count printed.

## T2. History to Parquet + baselines (owner: ____)
- Download one month (or more) of MediaWiki History dumps for the languages in `config.yaml`.
- Spark job: convert to TextEvent rows (same filters as the live collector: articles only, edits and creations), write `events/`.
  Check the column names against the official dump README before mapping.
- Spark job: compute `baselines/` from `events/`.
- MapReduce (Hadoop Streaming) job doing the same conversion for one language; record run times for both.
- Done when: tests pass on a 1,000-line fixture dump, the month is in Parquet on Dataproc, and a small table of MapReduce vs Spark run times is in `docs/benchmarks.md`.

## T3. Dashboard + Wikidata lookup (owner: ____)
- Streamlit app reading MongoDB `alerts`: live list of the newest alerts, a per-topic activity chart, filters by language and run.
- `common/wikidata.py`: given `(lang, title)`, return the Wikidata ID and country, cached in MongoDB.
- Done when: the app runs against `tests/fixtures/alerts.json` loaded into a local MongoDB, and the lookup tests pass on saved API responses.

## T4. Report and slides skeleton (owner: T1's owner after T1 is done; everyone contributes from Dec 6)
- Business-report structure: executive summary, problem and market, solution, architecture, results, insights, limitations, next steps.
- Include a "Why Wikipedia" section (free, full history, ground truth, less noise) and how the shared format makes other text streams plug in.
- Done when: an outline with placeholder charts is shared with the team by Dec 4.

## Stretch. Bluesky collector (owner: first teammate to finish their task, only after T1–T3 are done)
- Connect to the public Jetstream feed for posts, turn hashtags into TextEvents, write to `events.text`.
- Done when: Bluesky alerts show up in the dashboard next to Wikipedia alerts.
