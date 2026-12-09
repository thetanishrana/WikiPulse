# WikiPulse pitch: speaker notes and timing

> **Timing is PROVISIONAL.** The repo does not state the presentation slot length. `docs/TASKS.md` (T4) says "Slides: at most 12 (confirm the slot length), timed dry run within the slot" and gives only the date (Wed Dec 9). **Please confirm the slot length.** The times below are word-count estimates at 140 words per minute, not a rehearsed dry run.

Deck: `slides/presentation.pptx`, 12 slides. The notes below are identical to the notes embedded in the deck.

## Timing breakdown (provisional)

| # | Slide | Words | Est. speaking time | Cumulative |
|---|---|---:|---:|---:|
| 1 | Title and value proposition | 81 | 0:35 | 0:35 |
| 2 | Problem | 100 | 0:43 | 1:18 |
| 3 | Market opportunity | 113 | 0:48 | 2:06 |
| 4 | Why Wikipedia | 100 | 0:43 | 2:49 |
| 5 | Solution and workflow | 118 | 0:51 | 3:40 |
| 6 | Product view | 116 | 0:50 | 4:30 |
| 7 | Architecture | 115 | 0:49 | 5:19 |
| 8 | Results: recall and delay | 97 | 0:42 | 6:01 |
| 9 | Results: precision and noise | 121 | 0:52 | 6:53 |
| 10 | TextEvent extensibility and Bluesky | 121 | 0:52 | 7:45 |
| 11 | Insights and limitations | 112 | 0:48 | 8:33 |
| 12 | Roadmap and closing | 118 | 0:51 | 9:24 |
| | **Total** | **1312** | **9:24** | |

### If the slot is a different length (scale each slide proportionally)

| Slot | Speaking budget (about 85% of slot, rest for Q&A) | Scale vs. current notes |
|---|---|---:|
| 8 min | 6:48 | 0.72x |
| 10 min | 8:30 | 0.90x |
| 15 min | 12:45 | 1.36x |
| 20 min | 17:00 | 1.81x |

If the slot is much shorter than the estimate, cut slides 4 (Why Wikipedia) and 7 (Architecture) to one sentence each and fold slide 9 into slide 8. If it is much longer, expand the live demo (`scripts/demo_replay.sh`, about 2 minutes) after slide 6.

## Validation notes

- Every figure in the deck comes from `docs/report.md` or the files it cites; the sources for each slide are listed under its notes.
- Market figures (slide 3) are external and marked as such in the report, with assumptions flagged.
- The Bluesky collector (slide 10) does not exist in the repo; the deck says so.
- The repo has no product screenshots. The story card on slide 6 is an illustrative rendering of a real alert; replace it with a screenshot of `http://localhost:8000/?run=demo` after `scripts/demo_replay.sh` if you want a live capture.
- Report section 7 insight counts differ from section 6.1 (the report notes this); the deck uses section 6.1 for recall and section 7 only for the insights it labels.

## Notes by slide

### Slide 1: Title and value proposition (about 0:35)

Good afternoon. WikiPulse watches Wikipedia's public edit stream and turns sudden bursts of editing into ranked, multilingual stories within minutes. It runs on four languages, English, Spanish, German and French, and when it fires, the median delay from the first edit in the window is 6.4 minutes. I want to be straight about where we are: the engineering works end to end and is tested, while the detector's quality is the open question. I will show you the evidence either way.

*Sources: docs/report.md §1, §6.1*

### Slide 2: Problem (about 0:43)

Newsrooms, analysts and risk teams want to know something is happening before it shows up in the feeds they already watch. Wire services, social media and search trends each tend to be paywalled, noisy, or biased toward what one platform's users talk about. So our question is narrow: can the rate of collaborative editing on an encyclopedia be an early, language-aware signal that a real event is underway? Our intended users are analysts and journalists who want one ranked list of what is heating up right now, with country and Wikidata enrichment, and a view of which languages react first.

*Sources: docs/report.md §2; docs/PLAN.md*

### Slide 3: Market opportunity (about 0:48)

A framing note first: the repo contains no market research of ours, so everything on this slide is external and was checked on December 8th. Published 2026 estimates put media monitoring and social listening at roughly six to seven point three billion dollars, growing ten to twelve percent a year. That is the whole category, mostly brand and PR monitoring, so please do not multiply it into a forecast. Our wedge is independent journalists, regional newsrooms and OSINT researchers who are priced out of enterprise tools. The three price tiers are hypotheses and no customer has been interviewed. Given our results, the free or open-source tier is the only defensible first step today.

*Sources: docs/report.md §2 (external sources, checked 2026-12-08; not repo data)*

### Slide 4: Why Wikipedia (about 0:43)

Why Wikipedia as the sensor? Six reasons, all visible in the code. It is an open, free, real-time stream with resumable event IDs. Every event carries structured metadata, so there is no scraping. It is multilingual by construction, and Wikidata links the same item across languages. The Current Events portal gives us free ground truth. Editors are hashed at ingestion and we only need distinct counts, not identities. And we can replay history through the identical job. The trade-off is real: edits lag events, many notable events attract few edits, and a lot of activity is maintenance rather than news.

*Sources: docs/report.md §3*

### Slide 5: Solution and workflow (about 0:51)

Here is the whole method. Each edit becomes a source-agnostic TextEvent. Spark counts edits and distinct human editors per topic in fifteen-minute windows, sliding every five minutes. A window alerts when at least three distinct non-bot editors are involved and the score is at least four, where score is the edit count minus the topic's baseline mean, divided by its standard deviation with a floor of one. One honest detail: learned baselines barely change this, because only 60 of about 30,000 have a deviation above the floor. In practice the rule is at least five edits by three humans in fifteen minutes. The same Spark job runs live and in backtests, so what we measure is what ships.

*Sources: docs/report.md §4; config.yaml*

### Slide 6: Product view (about 0:50)

This is what a user sees. Alerts about the same subject in different languages merge into one story, ranked by how many people are editing, with a boost per extra language and a fade as it goes quiet. Each story explains itself: how many different people, how many edits, against a normal quarter hour. Routine pages such as sports seasons, tournaments and lists are hidden by default, and a badge warns if no alert has appeared for 45 minutes, so silence is not mistaken for a calm world. One caveat: the repo has no screenshots, so this card is an illustrative rendering of a real alert from November 30th, not a capture of the live page.

*Sources: web/static/app.js, web/app.py; docs/report.md §4; snapshots alerts.jsonl (real alert, 2026-11-30)*

### Slide 7: Architecture (about 0:49)

Architecture, left to right. A collector reads the Wikimedia stream, filters to articles in four languages, hashes editors and publishes TextEvents to Kafka. Spark Structured Streaming scores windows against baselines and writes alerts to Kafka and MongoDB, upserted so retries never duplicate. A FastAPI page reads MongoDB. Below, a Parquet archive feeds the baselines job, and an evaluation lab replays history through the same job and scores it against the portal. Engineering evidence: 216 tests pass on fixtures with no Kafka or internet and CI is green; a month of history, 4.7 million rows, validated with none invalid; and the MapReduce versus Spark benchmark shows no meaningful difference, 50.7 versus 52.2 seconds, on one machine.

*Sources: docs/report.md §4, §5; docs/benchmarks.md*

### Slide 8: Results: recall and delay (about 0:42)

Now the results: six days of live English data, scored against the Wikipedia Current Events portal. Against a plain edit-count baseline at similar alert volume, WikiPulse is ahead but in the same range: 0.7 percent recall on all 441 portal articles versus 0.4, and 1.8 percent versus 1.2 on the 164 detectable ones. When it fires, it is fast: median 6.4 minutes and 90th percentile 11.9, against 9.0 and 13.0 for the baseline. Delay for portal-confirmed alerts rests on only three alerts, so treat it as anecdotal. We will not dress this up: recall is very low.

*Sources: docs/report.md §6.1; docs/results.md*

### Slide 9: Results: precision and noise (about 0:52)

Precision comes from a hand-labeled sample of 100 alerts, judged by two people. Thirty were dropped because someone said unsure. Of the remaining 70, 13 were real events: 18.6 percent, with an interval of 11 to 29 and a kappa of 0.63. That is the unfiltered detector, and many alerts were reverts and cleanup. With the revert filter, live since December 8th, alert topics per day fell from 132.6 to 41.8 at the same recall in the sweep. In a replay, 64 percent of kept alerts, 18 of 28, were real on one labeler's labels, and 73 percent, 11 of 15, under the two-labeler rule. Read that as a direction, not a rate: the intervals run roughly 39 to 89 percent.

*Sources: docs/report.md §6.3, §6.4; labels/labeling_results_drop_unsure.json*

### Slide 10: TextEvent extensibility and Bluesky (about 0:52)

The business value of the TextEvent contract is that a new stream costs one collector. Nine required fields: ID, source, times, language, topic, hashed user, bot flag and action. Everything downstream, from the Kafka key to the Parquet partitions, baselines and alert IDs, keys off that shape. Bluesky is mapped in the contracts doc and sketched in the report, but to be clear, no Bluesky collector exists; it is a stretch goal. Unchanged downstream would be the Kafka key, windows, archive and distinct-user counting. Before shipping we would fix four things: unique event IDs per post and topic, because deduplication would drop a second hashtag; keep the revert filter off post text; add a bot signal; and set thresholds per source.

*Sources: docs/report.md §10; docs/CONTRACTS.md; common/schema.py*

### Slide 11: Insights and limitations (about 0:48)

The key insight explains the low recall. Of 441 portal articles, 37 percent had even one edit in a 15-minute window on their day, and only about 7 percent had three or more. So any detector needing a three-edit burst has a ceiling near 7 percent, and most notable events simply do not create bursts. Other findings, all small-sample: English alerted first on both topics alerted in several languages, and among topics with a country, the United States leads at 34 percent. Limitations: five to six days of data, English-only recall, a curated English ground truth that undercounts real events, thin baselines, and category rankings that rest on a single alerted article.

*Sources: docs/report.md §6.2, §7, §8*

### Slide 12: Roadmap and closing (about 0:51)

Where next, ordered by expected impact. One: fix the target, with a second ground-truth source and a larger labeled sample under a clearer rubric. Two: make the revert filter the default everywhere and re-tune thresholds over a longer, uniform period. Three: add features beyond counts, such as edit-size change, edit-summary keywords and cross-language co-alerts. Four: add a second stream through TextEvent, starting with Bluesky, to test whether combining sources lifts recall. To close: today we have a complete, tested pipeline and an honest evaluation. The next step is a free or open-source tier with journalists and OSINT researchers, who can tell us whether the signal is worth paying for. Thank you, and I am happy to take questions.

*Sources: docs/report.md §9; §2 (free tier conclusion)*
