import json

from common.config import load_config
from streaming.detect import aggregate_windows, parse_events, score_alerts
from streaming.sinks import make_alert_docs

CFG = load_config()  # window 15/5, min_unique_users 3, min_score 4, default baseline 0.5/1.0


def _ev(i, topic, user, time, bot=False, lang="en"):
    return json.dumps(
        {"event_id": f"e{i}", "source": "wikipedia", "event_time": time, "lang": lang,
         "topic": topic, "user": user, "is_bot": bot}
    )


def _events_df(spark, rows):
    return parse_events(spark.createDataFrame([(r,) for r in rows], ["value"]))


def _alerts(spark, rows, baselines=None):
    windows = aggregate_windows(_events_df(spark, rows), CFG)
    return [r.asDict() for r in score_alerts(windows, baselines, CFG).collect()]


def test_spike_with_enough_users_alerts_in_every_overlapping_window(spark):
    # 5 edits by 4 distinct humans inside one 5-minute slot -> in 3 overlapping 15-min windows.
    rows = [_ev(i, "Quake", u, "2026-11-01T12:01:00Z") for i, u in enumerate("abcda")]
    rows.append(_ev(9, "Quake", "e", "2026-11-01T12:02:00Z"))
    alerts = _alerts(spark, rows)
    assert len(alerts) == 3
    a = min(alerts, key=lambda r: r["window_start"])
    assert (a["topic"], a["event_count"], a["unique_users"]) == ("Quake", 6, 5)
    assert a["window_start"].endswith("Z") and a["baseline_mean"] == 0.5
    assert a["score"] == 5.5  # (6 - 0.5) / max(1.0, 1.0)


def test_too_few_users_or_low_score_does_not_alert(spark):
    few_users = [_ev(i, "A", "x" if i % 2 else "y", "2026-11-01T12:01:00Z") for i in range(10)]
    low_score = [_ev(20 + i, "B", u, "2026-11-01T12:01:00Z") for i, u in enumerate("abc")]  # 3 events
    assert _alerts(spark, few_users + low_score) == []


def test_bots_count_as_events_but_not_as_users(spark):
    humans = [_ev(i, "C", u, "2026-11-01T12:01:00Z") for i, u in enumerate("ab")]
    bots = [_ev(10 + i, "C", f"bot{i}", "2026-11-01T12:01:00Z", bot=True) for i in range(6)]
    assert _alerts(spark, humans + bots) == []  # 8 events but only 2 human users


def test_topics_are_separate_per_language(spark):
    en = [_ev(i, "Same", u, "2026-11-01T12:01:00Z", lang="en") for i, u in enumerate("abcde")]
    fr = [_ev(10 + i, "Same", u, "2026-11-01T12:01:00Z", lang="fr") for i, u in enumerate("ab")]
    assert {a["lang"] for a in _alerts(spark, en + fr)} == {"en"}


def test_baseline_suppresses_alert_for_normally_busy_topic(spark):
    rows = [_ev(i, "Busy", u, "2026-11-01T12:01:00Z") for i, u in enumerate("abcdefghij")]
    assert len(_alerts(spark, rows)) == 3  # default baseline: a 10-event window is a spike
    baselines = spark.createDataFrame(
        [("wikipedia", "en", "Busy", 15, 9.0, 2.0)],
        ["source", "lang", "topic", "window_minutes", "mean_count", "std_count"],
    )
    assert _alerts(spark, rows, baselines) == []  # (10 - 9) / 2 = 0.5


def test_make_alert_docs_ids_types_and_first_seen():
    row = {"source": "wikipedia", "lang": "en", "topic": "Quake", "window_start": "2026-11-01T12:05:00Z",
           "window_end": "2026-11-01T12:20:00Z", "event_count": 6, "unique_users": 5,
           "baseline_mean": 0.5, "baseline_std": 1.0, "score": 5.5}
    earlier = dict(row, window_start="2026-11-01T12:00:00Z")
    docs = make_alert_docs([row, earlier], "live", {})
    assert docs[0]["alert_id"] == "wikipedia|en|Quake|2026-11-01T12:05:00Z"
    assert {d["first_seen"] for d in docs} == {"2026-11-01T12:00:00Z"}
    assert docs[0]["run_id"] == "live" and docs[0]["topic_id"] is None and docs[0]["country"] is None
    # Already stored earlier first_seen wins over this batch.
    kept = make_alert_docs([row], "live", {("wikipedia", "en", "Quake"): "2026-10-31T00:00:00Z"})
    assert kept[0]["first_seen"] == "2026-10-31T00:00:00Z"
