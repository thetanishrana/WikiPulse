# Results

Run `live`, language `en`, 4 days: 2026-12-01 to 2026-12-04 (UTC). Regenerate with `python -m eval.metrics` (see the module docstring for the exact command and definitions).

Alerts before 2026-12-04T21:46Z used the default baseline; later alerts used the learned baselines.

| Measure | WikiPulse | Edit-count baseline, 9+ edits (+21% volume) | Edit-count baseline, 10+ edits (-14% volume) |
|---|---|---|---|
| Alert topics per day | 99.8 | 121.0 | 86.0 |
| Recall, all portal articles | 0.3% (304 articles) | 0.0% | 0.0% |
| Recall, detectable articles | 1.6% (63 articles) | 0.0% | 0.0% |
| Delay, all alerts (median / 90th pct) | 6.5 / 12.0 min (n=398) | 9.0 / 13.1 min (n=484) | 9.5 / 13.3 min (n=344) |
| Delay, portal-confirmed alerts | 10.1 / 10.1 min (n=1) | n/a | n/a |
| Alerts that are on the portal (lower bound of precision) | 1.0% | 0.2% | 0.3% |

No whole-number threshold lands within 10% of WikiPulse's volume, so the two nearest are shown.
Portal titles resolved to a Wikipedia page: 342 of 342 (100.0%).

## Definitions
- **Recall**: share of portal articles with an alert window starting on the portal date or the next UTC day. Ongoing-story labels (link-only bullets, whose text equals the title) are excluded. *Detectable* means the article had at least one edit that day in our archive. An article matches under its portal title or its current canonical title, because pages get renamed.
- **Delay**: minutes from the first edit in the alert's first window of the day to the edit that made it fire, computed from the archive in event time.
- **Alert topics per day**: distinct topics with a window starting that day.
- **Edit-count baseline**: alert when an English topic has at least N edits in 15 minutes (no editor counts, no baselines).
