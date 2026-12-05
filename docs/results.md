# Results

Run `live`, language `en`, 5 days: 2026-11-30 to 2026-12-04 (UTC). Regenerate with `python -m eval.metrics` (see the module docstring for the exact command and definitions).

Alerts before 2026-12-04T21:46Z used the default baseline; later alerts used the learned baselines.

| Measure | WikiPulse | Edit-count baseline, 10+ edits (-9% volume) |
|---|---|---|
| Alert topics per day | 94.4 | 86.0 |
| Recall, all portal articles | 0.3% (388 articles) | 0.0% |
| Recall, detectable articles | 0.7% (137 articles) | 0.0% |
| Delay, all alerts (median / 90th pct) | 6.5 / 11.9 min (n=472) | 9.5 / 13.3 min (n=430) |
| Delay, portal-confirmed alerts | 10.1 / 10.1 min (n=1) | n/a |
| Alerts that are on the portal (lower bound of precision) | 1.1% | 0.2% |

A baseline threshold lands within 10% of WikiPulse's volume.
Portal titles resolved to a Wikipedia page: 433 of 433 (100.0%).

## How much could any burst detector catch?

Of the 388 portal articles, how many had a 15-minute window with at least k edits on their portal day or the next (an upper bound on recall for a detector that needs k edits):

| k edits in 15 minutes | 1 | 3 | 5 | 8 | 10 | 15 |
|---|---|---|---|---|---|---|
| Articles | 137 (35.3%) | 22 (5.7%) | 5 (1.3%) | 0 (0.0%) | 0 (0.0%) | 0 (0.0%) |

Alert topics per day by language (WikiPulse): de 12.0, en 94.4, es 17.8, fr 7.0.

## Definitions
- **Recall**: share of portal articles with an alert window starting on the portal date or the next UTC day. Ongoing-story labels (link-only bullets, whose text equals the title) are excluded. *Detectable* means the article had at least one edit in a 15-minute window starting on those two days, in our archive. An article matches under its portal title or its current canonical title, because pages get renamed.
- **Delay**: minutes from the first edit in the alert's first window of the day to the edit that made it fire, computed from the archive in event time.
- **Alert topics per day**: distinct topics with a window starting that day.
- **Edit-count baseline**: alert when an English topic has at least N edits in 15 minutes (no editor counts, no baselines).
