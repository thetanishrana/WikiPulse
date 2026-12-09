# WikiPulse: Technical Report

Real-time detection of breaking world events from Wikipedia's live edit stream.
NYU CS-GY 6513 Big Data, Fall 2026 final project. Report generated 2026-12-08 from the contents of the repository.

> **Provenance.** Every number below comes from files in this repo (`docs/results.md`, `docs/sweep*.md`, `docs/results/*.json`, `labels/*.json`, `config.yaml`). Statements about the market and about other platforms are general reasoning, not repo data, and are marked as such. Where the repo has no data, a placeholder says so.

---

## 1. Executive Summary

WikiPulse watches the Wikimedia `recentchange` stream, converts each article edit into a source-agnostic `TextEvent`, and runs a Spark Structured Streaming job that counts edits and distinct human editors per topic in 15-minute windows (sliding every 5 minutes). Windows whose count is far above a per-topic baseline fire an alert, which is stored in MongoDB and shown on a web page that ranks live stories by heat. The same Spark job is used for live runs and for historical backtests.

What exists and works end to end:
- A live pipeline: collector -> Kafka -> Parquet archive and Spark detector -> Kafka `alerts` + MongoDB -> FastAPI web page.
- Four Wikipedia languages (`en`, `es`, `de`, `fr`), article namespace only.
- An evaluation harness: replayer, Wikipedia "Current Events" portal parser as ground truth, metrics, a parameter sweep, and a two-person labeling study.
- A privacy-conscious schema (usernames are salted SHA-256 hashes) and a documented contract (`docs/CONTRACTS.md`).

What the evidence says about quality (honest reading):
- **Recall against the Current Events portal is very low**: 0.7% of 441 portal articles (1.8% of the 164 "detectable" ones) on the 6-day live run. This is above, but in the same range as, a simple edit-count baseline (0.4% / 1.2%).
- **Delay is short** when it fires: median 6.4 min, 90th percentile 11.9 min from the first edit in the window (n=607 alerts).
- **Precision is low**: in a 100-alert hand-labeled sample, 30 alerts were dropped because at least one labeler said unsure. Of the 70 remaining, 13 were judged real events and 57 not events, giving 18.6% precision (95% CI 11.2% to 29.2%). Labeler agreement on those 70 was 0.86 (Cohen's kappa 0.63).
- **Alert volume is high** (about 101 English alert topics per day on the live run) because the config was tuned for sensitivity, and revert-like edits inflated it. Ignoring them cut the sweep's volume from 132.6 to 41.8 topics per day at the same recall.

Bottom line: the engineering is complete and reusable; the detector as tuned is better at surfacing "unusually busy pages" than at surfacing newsworthy events, and the portal ground truth shows that most notable events do not generate enough concurrent edits to cross any burst threshold.

---

## 2. Problem and Market

**Problem.** Newsrooms, analysts and risk teams want to know that something is happening before it appears in feeds they already watch. Conventional signals (wire services, social media, search trends) are either paywalled, noisy, or biased toward what a given platform's users talk about. The question WikiPulse asks: can the rate of collaborative editing on an encyclopedia act as an early, language-aware signal that a real-world event is underway?

**Intended users** (from `docs/PLAN.md`, which frames the deliverable as a business report): analysts and journalists who want a ranked list of "what is heating up right now", with country and Wikidata topic enrichment, and a view of which languages react first.

**Market.** The repo contains **no market sizing, customer research, or competitor analysis**, so everything in this table is external (third-party market reports, vendor pricing pages and procurement data, checked 2026-12-08) and is not a WikiPulse result. Research firms define the market differently and disagree, so ranges are given. Items marked *assumption* have no source behind them.

| Item | Value |
|---|---|
| Target segment size | **TAM** (media monitoring and social listening software): about **$6.0B to $7.3B in 2026**, growing roughly **10% to 12% a year** (published 2026 estimates: Mordor Intelligence $5.99B, IMARC $6.2B, Fortune Business Insights $7.34B). Narrower definitions give less, for example about $2.9B for AI media monitoring software only.<br>**SAM:** newsrooms, digital journalism desks, OSINT and geopolitical-risk analysts, and trust and safety teams that need real-time, multilingual breaking-event alerts. *Assumption:* roughly 15,000 to 25,000 mid-size to enterprise editorial and intelligence organizations worldwide; no source found for this count. For scale, Dataminr says over 1,500 newsrooms use its news product and over 200 public-sector organizations use First Alert.<br>**SOM (initial wedge):** independent investigative journalists, regional newsrooms and OSINT researchers who are priced out of enterprise wire and risk platforms. Not sized. |
| Competing products (media monitoring, social listening, trend tools) | **Real-time risk and breaking-event alerting:** Dataminr (First Alert for the public sector, Pulse for companies, Dataminr for News), Factal (alerts verified by journalists), Samdesk.<br>**Enterprise media and social intelligence:** Meltwater, Brandwatch, Sprinklr, Talkwalker.<br>**Trend discovery and editorial monitoring:** NewsWhip Spike (quote-only pricing); Google Trends (free); BuzzSumo; CrowdTangle, which Meta shut down on 2024-08-14 and replaced with the Meta Content Library, open only to academic and nonprofit researchers, so most newsrooms lost it; the Wikipedia Current Events portal and Hatnote's Listen to Wikipedia (free, and closest to WikiPulse's data source, but neither is an alerting product; Hatnote from general knowledge). |
| Willingness to pay | **Free / open-source ($0/mo):** individual journalists, academics and OSINT hobbyists. High adoption, no direct revenue; top-of-funnel and validation.<br>**Pro / small desk ($49 to $199 per seat per month):** independent newsrooms, boutique risk consultancies, regional editors who now use Google Trends or entry-level tools. Anchors: Brand24 Individual $199/mo (billed annually), BuzzSumo from $199/mo billed monthly ($159 billed annually). The $49 floor is an *assumption*.<br>**Enterprise / API feed ($10,000 to $50,000+ per year):** large newsrooms and corporate security teams. Anchors (Vendr buyer data): Meltwater median about $25,800/yr (typically $5,400 to $57,000), Brandwatch median about $50,000/yr (about $19,500 to $81,000); Dataminr First Alert is listed on AWS Marketplace at $30,000 per single-user license for 12 months. For a low-latency API or webhook feed, an initial $500 to $2,000 per month is an *unvalidated assumption*. |

How the numbers should be read:
- The TAM is the whole media-monitoring market, mostly brand and PR monitoring. The SAM and SOM are narrower segments that are not derived from it, so none of the three should be multiplied into a revenue forecast.
- The tiers and the $500 to $2,000 per month figure are hypotheses. No customer has been interviewed or asked to pay.
- They also sit awkwardly with the results in Sections 6 and 8: recall of 0.7%, precision of about 19% to 22% and about 101 English alert topics per day are far from what paid alerting products sell. On current evidence the free or open-source tier is the only defensible first step.

General context (not from the repo): event detection is a known product category, usually built on social media or news feeds. A Wikipedia-based signal is a lower-cost, openly licensed, multilingual complement rather than a replacement.

---

## 3. Why Wikipedia

Reasons visible in the code and config:

1. **Open, real-time, free feed.** `https://stream.wikimedia.org/v2/stream/recentchange` is a public Server-Sent Events stream with resumable event IDs (`Last-Event-ID`). The collector resumes after the server's periodic disconnects and after restarts (state file `data/state/wikipedia_last_event_id.txt`).
2. **Structured metadata, no scraping.** Each event carries the title, wiki, editor, bot flag, edit size and edit summary.
3. **Multilingual by construction.** The wiki code (`enwiki`, `dewiki`, ...) gives the language; the same Wikidata item links articles across languages, which enables the cross-language lead/lag analysis.
4. **Free ground truth.** The Wikipedia "Portal:Current events" pages list notable events per day, parsed by `eval/portal.py` into `data/ground_truth`. Few other streams come with a labeled history.
5. **Privacy-friendlier than social posts.** Editors are hashed at ingestion; the pipeline only needs distinct counts, not identities.
6. **Replayable history.** The stream itself replays about 7 days (noted in `docs/PLAN.md`), and the Parquet archive allows repeated backtests through the identical job.

Trade-offs (see Limitations): Wikipedia edits lag events, many notable events attract few edits, and a lot of activity is maintenance rather than news.

---

## 4. Solution

**Detection method** (`streaming/detect.py`, parameters in `config.yaml`):

- Key: `(source, lang, topic)`.
- Windows: 15 minutes, sliding every 5 minutes, with a 10-minute watermark; duplicates by `event_id` are dropped within the watermark.
- Per window: `event_count` and `unique_users` (distinct non-bot editors).
- Score: `score = (event_count - baseline_mean) / max(baseline_std, min_std)`.
- Alert rule: `unique_users >= 3` and `score >= 4.0`.
- Baselines: per-topic mean and standard deviation from the Parquet archive (`batch/baselines.py`); topics with too little history get a default baseline (mean 0.5, std 1.0; `min_std` 1.0).
- Optional revert filter: with `ignore_revert_edits: true`, revert-like edits (undo, rollback, vandalism cleanup; `common/reverts.py`) are not counted. **In the current `config.yaml` this is `true`, enabled for the live run since 2026-12-08T15:50Z; alerts before that counted reverts.** (The README still says it is off by default.)
- Enrichment: alerted topics get a Wikidata ID and country via the MediaWiki API and SPARQL, cached in MongoDB, best effort and never blocking alerts.
- Output: alerts go to Kafka `alerts` and are upserted into MongoDB (`wikipulse.alerts`, unique on `(run_id, alert_id)`), so replays and retries never duplicate.

**Serving.** FastAPI app (`web/`) on port 8000 groups alerts into stories (`dashboard/stories.py`) ranked by heat, with a staleness badge if no alert window appears for 45 minutes. An earlier Streamlit dashboard also exists.

**Evaluation tooling.** `eval/replay.py` (backtests into `events.replay`), `eval/portal.py` (ground truth), `eval/metrics.py` (recall, delay, volume versus an edit-count baseline), `eval/sweep.py` (grid over window / min editors / min score, plus `check` to confirm the sweep matches Spark), `eval/insights.py` (language, country, category analyses), `eval/labeling.py` (precision study).

**Engineering practices.** Docker Compose stack, pinned and hashed dependencies, `ruff`, CI, git hooks that block secrets, 18 test modules that run on fixtures without Kafka or internet (their pass/fail status was not checked for this report), and a data snapshot export/import.

---

## 5. Architecture

```mermaid
flowchart LR
    subgraph Source["Source"]
        WM["Wikimedia recentchange<br/>SSE stream"]
    end

    subgraph Ingest["Ingest (ingest/)"]
        COL["wikipedia.py<br/>filter ns=0, edit/new, 4 langs<br/>hash user, map to TextEvent"]
    end

    subgraph Kafka["Kafka"]
        RAW[("raw.wikipedia")]
        EVT[("events.text<br/>key = source|lang|topic")]
        REP[("events.replay")]
        ALR[("alerts")]
    end

    subgraph Store["Storage"]
        ARC["archiver.py + compact.py"]
        PQ[("Parquet events/<br/>source / lang / date")]
        BASE[("Parquet baselines/")]
        GT[("Parquet ground_truth/<br/>Current Events portal")]
        MONGO[("MongoDB alerts<br/>+ wikidata_cache")]
    end

    subgraph Batch["Batch (batch/, eval/)"]
        BL["baselines.py<br/>mean/std per topic"]
        RPL["replay.py"]
        POR["portal.py"]
        MET["metrics.py / sweep.py /<br/>insights.py / labeling.py"]
    end

    subgraph Stream["Spark Structured Streaming (streaming/detect.py)"]
        DET["parse, dedup, optional revert filter<br/>15 min window / 5 min slide<br/>count + distinct humans<br/>join baseline, score, threshold"]
        WD["Wikidata enrichment<br/>topic_id, country"]
    end

    subgraph Serve["Serving"]
        WEB["web/ FastAPI + HTML/JS<br/>stories ranked by heat"]
        ST["Streamlit (earlier)"]
    end

    WM --> COL
    COL --> RAW
    COL --> EVT
    EVT --> ARC --> PQ
    EVT --> DET
    PQ --> BL --> BASE
    BASE --> DET
    PQ --> RPL --> REP --> DET
    POR --> GT
    DET --> WD --> ALR
    DET --> MONGO
    ALR --> MONGO
    MONGO --> WEB
    MONGO --> ST
    MONGO --> MET
    GT --> MET
    PQ --> MET
```

**Design notes**
- Live and backtest runs use the same Spark job; only `--run-id`, `--events-topic` and `--starting-offsets` differ, so measured behavior reflects production behavior.
- Keying Kafka messages by `source|lang|topic` keeps one topic's events in one partition.
- Alert windows can be emitted repeatedly as they grow (`update` output mode); the upsert key makes this idempotent.
- Spark is tuned for small data (`shuffle_partitions: 4`), trigger every 30 seconds.
- Kafka and MongoDB bind to `127.0.0.1` with no authentication (documented in the README); they must not be published.

---

## 6. Results

Source: `docs/results.md` (run `live`, language `en`, 2026-12-01 to 2026-12-06 UTC). Alerts before 2026-12-04T21:46Z used the default baseline; later alerts used learned baselines. This run counted revert-like edits.

### 6.1 WikiPulse versus an edit-count baseline

The baseline alerts when an English topic has at least N edits in 15 minutes. No integer N matches WikiPulse's volume within 10%, so the two nearest are shown.

| Measure | WikiPulse | Edit-count, 9+ edits (+24% volume) | Edit-count, 10+ edits (-14% volume) |
|---|---|---|---|
| Alert topics per day | 101.2 | 125.2 | 87.2 |
| Recall, all portal articles | 0.7% (441 articles) | 0.4% | 0.2% |
| Recall, detectable articles | 1.8% (164 articles) | 1.2% | 0.6% |
| Delay, all alerts (median / p90) | 6.4 / 11.9 min (n=607) | 9.0 / 13.0 min (n=751) | 9.3 / 13.2 min (n=523) |
| Delay, portal-confirmed alerts | 10.6 / 13.2 min (n=3) | 11.4 / 11.8 min (n=2) | 11.0 / 11.0 min (n=1) |
| Alerts that are on the portal (lower bound of precision) | 1.7% | 0.4% | 0.4% |

Portal titles resolved to a Wikipedia page: 482 of 482. Alert topics per day by language: de 9.2, en 101.2, es 15.3, fr 5.3.

Caveat: "recall" counts only 3 portal-confirmed alerts' worth of delay data; delay for portal-confirmed alerts has n of 1 to 3 and should be treated as anecdotal.

### 6.2 Ceiling on recall for any burst detector

Of the 441 portal articles, how many had a 15-minute window with at least *k* edits on the portal day or the next:

| k edits in 15 min | 1 | 3 | 5 | 8 | 10 | 15 |
|---|---|---|---|---|---|---|
| Articles | 164 (37.2%) | 32 (7.3%) | 10 (2.3%) | 2 (0.4%) | 1 (0.2%) | 1 (0.2%) |

With the production rule requiring 3 distinct editors, the upper bound for any detector that needs a burst of about 3 edits is roughly 7%, and WikiPulse is far below even that.

### 6.3 Precision (hand-labeling study)

Source: `labels/labeling_results_drop_unsure.json`, from 100 sampled alerts labeled by two people. This is the figure the report uses.

| Rule | n judged | Real | Not event | Unsure | Precision | 95% CI | Agreement | Cohen's kappa |
|---|---|---|---|---|---|---|---|---|
| Rows where either labeler said unsure are dropped; a real/not-event conflict counts as not event | 70 | 13 | 57 | 0 | 18.6% | 11.2% to 29.2% | 0.86 | 0.63 |

About one in five judged alerts was a real event, and the interval is wide because only 70 alerts were judged. Dropping the 30 "unsure" rows removes the hardest cases, so this figure should be read as precision among alerts the labelers could decide on. The earlier variant in `labels/labeling_results.json` (unsure excluded, 60 judged, 21.7% precision, kappa 0.28) is not used here. Whether the sample came from the revert-inclusive or revert-excluded alert stream is not recorded in the files inspected.

### 6.4 Parameter sweeps

Source: `docs/sweep.md` and `docs/sweep_no_reverts.md`, 5 days (2026-11-30 to 2026-12-04), baselines in `data/baselines`, titles matched as written (redirects not resolved, so recall here is lower than in 6.1). Target: at most 60 alert topics per day with detectable recall no more than 10% below current settings.

| Setting (window / min editors / min score) | Reverts counted: topics/day | Reverts ignored: topics/day | Detectable recall (en) | Delay median / p90 (ignored) |
|---|---|---|---|---|
| 15 / 3 / 4 (current thresholds) | 132.6 | **41.8** | 0.8% (1/134) | 10.0 / 12.8 min |
| 15 / 4 / 4 | 54.2 | 14.4 | 0.8% (1/134) | 10.1 / 13.3 min |
| 15 / 3 / 5 | 95.0 | 29.4 | 0.8% (1/134) | 10.6 / 12.7 min |
| 30 / 3 / 6 | 96.6 | 45.4 | 0.8% (1/134) | 19.8 / 26.6 min |
| 10 / 3 / 4 | 93.0 | not run | 0.8% (1/134) | 4.4 / 7.9 min (reverts counted) |

Reading: with reverts counted, current thresholds miss the 60-per-day target (132.6/day). Ignoring reverts cuts volume by about 68% with no recall loss in this sample. Raising the score to 6 or more drops recall to zero in this sample. Delay is dominated by window length. Recall differences are measured on a single detectable hit, so no setting can be called better on recall.

### 6.5 Output artifacts present in the repo

Insight JSON and figures for 2026-12-01 to 2026-12-05 (`docs/results/insights_*.json`, `docs/figures/insight_*.png`) are summarized in Section 7. Raw run files (`live_2026-12-01_2026-12-06.json`, sweep checks) are in `docs/results/`. These JSON files were not opened in full for this report.

Note on inconsistent date ranges: Section 6.1 uses 6 days (441 portal articles), the insights use 5 days (304 portal articles), and the sweeps use 5 days with a different date span and no redirect resolution. Numbers are not directly comparable across these.

---

## 7. Insights

All from `docs/results/insights_*_live_2026-12-01_2026-12-05.json` unless stated.

1. **Most notable events do not create bursts.** About 37% of portal articles had even one edit in a 15-minute window on their day, and only about 7% had three or more. Wikipedia edit bursts capture a narrow slice of what is newsworthy.
2. **Where recall exists it is concentrated.** Of 304 portal articles in the 5-day insight run, 1 was alerted (Law and crime, median delay 10.07 min, n=1). Other categories (Armed conflicts and attacks: 78 articles; Politics and elections: 45; Disasters and accidents: 22; Sports: 18; and so on) had no alerts. The report's own takeaway warns this is anecdotal.
3. **English leads, but the sample is tiny.** Only 2 topics alerted in two or more languages. English led both; Spanish followed by a median 12.5 min, French by 22.5 min, German by 65 min (1 topic). The authors note this also depends on each wiki's edit volume and on the default baseline.
4. **Wikidata coverage limits cross-language and geographic analysis.** 1,808 of 1,833 alert windows carry a Wikidata ID. For country, only 373 of 600 alerted topics (62%) resolve to one; among those, the United States leads with 128 topics (34%), followed by the United Kingdom (31, 8%), Canada (17), France (16), Spain (15), Germany (13) and India (12). The top three countries cover 47% of country-resolved topics.
5. **Reverts and maintenance are a large share of the noise.** Ignoring revert-like edits cut alert topics per day from 132.6 to 41.8 at the same thresholds (sweep). Tests and config already include a dedicated revert detector (`common/reverts.py`).
6. **Short delay is real.** When the detector fires, the median lag from the first edit in the window is 6.4 min and the 90th percentile 11.9 min, and the sweeps show delay is mostly set by window length (about 4 to 5 min at 10 minutes, about 20 min at 30 minutes).
7. **Labeler uncertainty is itself a result.** 30 of the 100 sampled alerts got an "unsure" from at least one labeler and were dropped, which shows that "is this a real event?" is ambiguous for many Wikipedia hot pages (ongoing stories, scheduled events, pages in the news for non-event reasons). On the 70 alerts both could judge, agreement was 0.86 (kappa 0.63).

---

## 8. Limitations

- **Very low recall against the portal** (0.7% on all articles). Even the best-case detectable subset is 1.8%. Conclusions about which categories or languages are fastest rest on one to a few alerts.
- **Low precision** (18.6% among the 70 judged alerts, 95% CI 11.2% to 29.2%; 30 of 100 sampled alerts were dropped as unsure) and **high alert volume** (about 101 English topics per day), which is not usable as a notification feed without more filtering.
- **Ground truth is incomplete and biased.** The Current Events portal is a curated English-language list. It misses regional events, many alerts that are real but not listed are counted as wrong, and portal pages may be edited after the event. `docs/results.md` calls the 1.7% on-portal rate a lower bound of precision for this reason.
- **Small sample and short window.** 5 to 6 days of live data, one language (`en`) for recall, no multi-month backtest in the repo (the README notes the history dump conversion "is not built yet").
- **Baselines are thin.** Alerts before 2026-12-04T21:46Z used the default baseline (mean 0.5, std 1.0), which flags many low-activity pages; learned baselines cover only days of history; topics with fewer than 5 events keep the default.
- **Cannot see many events.** Event types that produce few concurrent edits (see the ceiling table) are invisible to a burst detector.
- **Enrichment gaps.** 38% of alerted topics have no country; those without a Wikidata ID cannot be linked across languages.
- **Metadata change between runs.** The revert filter was switched on during the live run, so metrics before and after are not from identical settings.
- **Documentation drift.** The README says the revert filter is off by default and metrics are "not built yet", while `config.yaml` has it on and `eval/metrics.py` plus results exist.
- **Operational.** Single-node Docker; Kafka and MongoDB have no auth (loopback only); laptop sleep creates data gaps (called out in `docs/PLAN.md` risks); the detector reads baselines only at startup.
- **Not checked.** Test results, CI status, MapReduce vs Spark benchmark mentioned in `docs/PLAN.md` (no benchmark output was found in the files inspected), and the contents of `.env` (intentionally not read).

---

## 9. Next Steps

Ordered by expected impact, grounded in the results above:

1. **Fix the target definition.** Add a second ground-truth source (for example Wikipedia's "In the news" or Wikinews / Wikidata recent-event items) and score precision on a larger, labeled random sample with a clearer rubric to cut the "unsure" rate.
2. **Make revert filtering the default for all runs and re-measure** over a longer, uniform period; re-run the sweep to pick thresholds that meet the volume target (for example 15 / 3 / 4 with reverts ignored gives 41.8 topics/day, 15 / 4 / 4 gives 14.4/day).
3. **Add features beyond raw counts**: edit-size deltas (`size_delta` is already in the schema), edit-summary keywords, cross-language co-alerting, and links from already-hot pages to detect story clusters rather than single pages.
4. **Improve baselines**: longer history, seasonality (hour of week), and a better default for new pages; consider shrinking toward language-level priors.
5. **Quantify the ceiling.** Extend the "how much could any burst detector catch" analysis to other windows and to multi-day attention to decide whether a different signal (page views, links, new-page creation) is needed.
6. **Extend the language set** and run recall evaluation per language (needs non-English portals or Wikidata-linked ground truth).
7. **Scale and benchmark**: run the history replay on Dataproc/HDFS, finish the batch history conversion, and publish the MapReduce versus Spark benchmark promised in `docs/PLAN.md`.
8. **Add a second stream** (Bluesky, see Section 10) to test whether combining sources improves recall.
9. **Hardening**: auth on Kafka and MongoDB if ever exposed, alert on collector or detector stalls, update README to match config.

---

## 10. Extensibility: Plugging in Other Streams via `TextEvent`

### 10.1 The contract (from `common/schema.py`)

```python
@dataclass(frozen=True)
class TextEvent:
    event_id: str
    source: str
    event_time: str            # ISO-8601 UTC
    ingest_time: str           # ISO-8601 UTC
    lang: str
    topic: str
    user: str                  # salted SHA-256 hex digest
    is_bot: bool
    action: str                # "edit" | "new" | "post"
    topic_id: str | None = None
    size_delta: int | None = None
    text: str | None = None
    url: str | None = None

    def kafka_key(self) -> str:
        return f"{self.source}|{self.lang}|{self.topic}"
```

Required: `event_id, source, event_time, ingest_time, lang, topic, user, is_bot, action`. Optional: `topic_id, size_delta, text, url`. Users are hashed with `hash_user(user, salt)`. Everything downstream (Kafka key, Parquet partitions `source/lang/date`, baselines keyed on `(source, lang, topic)`, alert IDs, and the detector's `EVENT_SCHEMA`) uses this shape, so a new collector only has to emit valid `TextEvent` JSON on `events.text`.

### 10.2 How the existing Wikipedia collector maps

| TextEvent field | Wikipedia source (`ingest/wikipedia.py`) |
|---|---|
| `event_id` | `raw["meta"]["id"]` |
| `source` | `"wikipedia"` |
| `event_time` | `raw["timestamp"]` (epoch seconds -> ISO UTC) |
| `ingest_time` | collector receive time |
| `lang` | `wiki` minus `"wiki"` (`enwiki` -> `en`) |
| `topic` | `raw["title"]` |
| `user` | `hash_user(raw["user"], salt)` |
| `is_bot` | `raw["bot"]` |
| `action` | `"new"` or `"edit"` |
| `size_delta` | `length.new - length.old` |
| `text` | edit comment |
| `url` | `title_url` |

### 10.3 Concrete mapping for Bluesky

`docs/CONTRACTS.md` already lists the intended Bluesky mapping (as a stretch goal; **no Bluesky collector exists in the repo**). The Bluesky Jetstream firehose emits JSON commit events. The mapping below follows the contract and is a proposal, not existing code. Jetstream field names are from general knowledge of that API, not from the repo.

| TextEvent field | Bluesky (post commit) | Notes |
|---|---|---|
| `event_id` | `did` + `/` + `rkey` (+ `#topic` for multi-hashtag posts) | See the dedup caveat below |
| `source` | `"bluesky"` | |
| `event_time` | `time_us` (microseconds) -> ISO UTC | |
| `ingest_time` | collector receive time | |
| `lang` | first of the record's `langs`, else `"und"` | |
| `topic` | a hashtag (or tracked keyword), lowercased, without `#` | one event per topic in the post |
| `topic_id` | `None` | could later be mapped to a Wikidata ID |
| `user` | `hash_user(did, salt)` | |
| `is_bot` | `False` | no bot flag in the stream |
| `action` | `"post"` | |
| `size_delta` | `None` | |
| `text` | `record.text` | |
| `url` | `https://bsky.app/profile/{did}/post/{rkey}` | |

Sketch of the collector, mirroring `to_text_event` in `ingest/wikipedia.py`:

```python
# ingest/bluesky.py  (proposed, not in the repo)
import re
from datetime import UTC, datetime
from common.schema import TextEvent, hash_user

HASHTAG = re.compile(r"#(\w+)")

def to_text_events(msg: dict, *, salt: str, ingest_time: str, cfg: dict) -> list[TextEvent]:
    commit = msg.get("commit") or {}
    if msg.get("kind") != "commit" or commit.get("operation") != "create":
        return []
    if commit.get("collection") != "app.bsky.feed.post":
        return []
    record = commit.get("record") or {}
    text = record.get("text") or ""
    langs = record.get("langs") or []
    lang = langs[0] if langs else "und"
    if cfg["sources"]["bluesky"]["languages"] and lang not in cfg["sources"]["bluesky"]["languages"]:
        return []
    did, rkey = msg["did"], commit["rkey"]
    event_time = datetime.fromtimestamp(msg["time_us"] / 1e6, tz=UTC).isoformat().replace("+00:00", "Z")
    topics = {t.lower() for t in HASHTAG.findall(text)}
    return [
        TextEvent(
            event_id=f"{did}/{rkey}#{topic}",     # unique per (post, topic); see caveat
            source="bluesky",
            event_time=event_time,
            ingest_time=ingest_time,
            lang=lang,
            topic=topic,
            user=hash_user(did, salt),
            is_bot=False,
            action="post",
            text=text,
            url=f"https://bsky.app/profile/{did}/post/{rkey}",
        )
        for topic in topics
    ]
```

Example input and output:

```json
// Jetstream message (abridged)
{"did": "did:plc:abc123", "time_us": 1765213200000000, "kind": "commit",
 "commit": {"operation": "create", "collection": "app.bsky.feed.post", "rkey": "3kxyz",
            "record": {"text": "Big news tonight #Earthquake", "langs": ["en"]}}}

// Resulting TextEvent
{"event_id": "did:plc:abc123/3kxyz#earthquake", "source": "bluesky",
 "event_time": "2026-12-08T17:00:00+00:00", "ingest_time": "...", "lang": "en",
 "topic": "earthquake", "user": "<sha256 hex>", "is_bot": false, "action": "post",
 "topic_id": null, "size_delta": null, "text": "Big news tonight #Earthquake",
 "url": "https://bsky.app/profile/did:plc:abc123/post/3kxyz"}
```

### 10.4 What works unchanged, and what to check

Works unchanged (from the code inspected):
- `TextEvent.kafka_key()` -> `bluesky|en|earthquake`, so one topic stays in one partition.
- `streaming/detect.py`: `EVENT_SCHEMA` reads only `event_id, source, event_time, lang, topic, user, is_bot, text`; windows are keyed by `source, lang, topic`, so Bluesky and Wikipedia topics never mix.
- The Parquet archive partitions by `source` and `lang`, and the alert ID includes `source`.
- Distinct-user counting uses hashed DIDs, equivalent to hashed editor names.

Things to verify or change before shipping a Bluesky collector (these were found by reading `detect.py` and the contract; the files `archiver.py`, `baselines.py`, `reverts.py` and `stories.py` were not opened):
1. **`event_id` and deduplication.** The contract says `event_id = did + rkey`. But `detect.py` calls `dropDuplicatesWithinWatermark(["event_id"])`, so a post with two hashtags would lose its second event under that rule. Make `event_id` unique per (post, topic), as in the sketch, or amend `docs/CONTRACTS.md` (contract changes need approval per the file header).
2. **Revert filter.** `without_reverts` applies `spark_is_revert(lang, text)` to the `text` column. For Bluesky `text` is the post body, not an edit summary. Check that the filter only fires for `source == "wikipedia"`, or that the patterns cannot match post text, otherwise legitimate posts could be silently dropped.
3. **Bot filtering.** `is_bot` is always `False`, so bot accounts count toward `unique_users`. A labeler-based or heuristic bot flag would restore parity.
4. **Baselines and thresholds.** Social traffic has a different shape (volume, hashtag churn). Baselines and `min_unique_users`, `min_score` in `config.yaml` should become per-source settings; the schema already allows per-source baselines, but `detection` config is global.
5. **Topic identity.** Hashtags are free text and can be spammed. Normalization (lowercase, strip), an allowlist or minimum-user rule, and optional later `topic_id` linking to Wikidata would be needed.
6. **Config and Docker.** Add a `sources.bluesky` block (stream URL, languages, collection filter) to `config.yaml` and a collector service to `docker-compose.yml`, modeled on the Wikipedia collector's resume and backoff logic.
7. **Ground truth.** The Current Events portal is a Wikipedia-specific label set; evaluation on Bluesky needs its own labels or a cross-source evaluation.

Any other text stream (Reddit, Mastodon, news headlines, GDELT) follows the same recipe: write `to_text_events` that produces valid `TextEvent` rows with a unique `event_id`, publish them to `events.text`, and the archiver, detector, baselines, alerts and web page pick them up.

---

*Appendix: files read for this report.* Directory tree; `README.md`; `config.yaml`; `common/schema.py`; `ingest/wikipedia.py`; `streaming/detect.py`; `docs/CONTRACTS.md`; `docs/PLAN.md`; `docs/results.md`; `docs/sweep.md`; `docs/sweep_no_reverts.md`; `docs/results/insights_{languages,categories,countries}_*.json`; `labels/labeling_results.json`; `labels/labeling_results_drop_unsure.json`. Skipped: `.git`, caches, `.env`, lock files, raw Parquet data, snapshots, tests, web and dashboard sources, and the other `docs/results/*.json` run dumps.
