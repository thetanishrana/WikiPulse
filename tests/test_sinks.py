import json

from common.wikidata import WikidataInfo
from streaming.sinks import AlertSink

ROW = {"source": "wikipedia", "lang": "en", "topic": "Tokyo", "window_start": "2026-12-02T10:00:00Z",
       "window_end": "2026-12-02T10:15:00Z", "event_count": 9, "unique_users": 4,
       "baseline_mean": 0.5, "baseline_std": 1.0, "score": 8.5}


class FakeColl:
    """In-memory stand-in for the alerts collection that applies the real UpdateOne documents."""

    def __init__(self):
        self.docs, self.bulk_calls = {}, 0

    def find_one(self, flt, sort=None, projection=None):
        hits = [d for d in self.docs.values() if all(d.get(k) == v for k, v in flt.items())]
        return min(hits, key=lambda d: d["first_seen"]) if hits else None

    def bulk_write(self, ops):
        self.bulk_calls += 1
        for op in ops:
            key = (op._filter["run_id"], op._filter["alert_id"])
            new = key not in self.docs
            doc = self.docs.setdefault(key, dict(op._filter) if new else {})
            doc.update(op._doc.get("$set", {}))
            if new:
                doc.update(op._doc.get("$setOnInsert", {}))


class FakeKafka:
    def __init__(self):
        self.sent, self.flushes = [], 0

    def send(self, topic, key, value):
        self.sent.append((topic, key, json.loads(value)))

    def flush(self):
        self.flushes += 1


class FakeWikidata:
    def __init__(self, fail=False):
        self.fail, self.calls = fail, 0

    def lookup_many(self, lang, titles):
        self.calls += 1
        if self.fail:
            raise RuntimeError("wikidata down")
        return {t: WikidataInfo("Q1490", "Japan") for t in titles}


def _sink(wikidata=None, clock=None, cooldown=60.0):
    coll, kafka = FakeColl(), FakeKafka()
    kw = {"now": lambda: clock["t"]} if clock else {}
    sink = AlertSink("live", alerts_topic="alerts", coll=coll, kafka=kafka, wikidata=wikidata,
                     cooldown_seconds=cooldown, **kw)
    return sink, coll, kafka


def _stored(coll):
    (doc,) = coll.docs.values()
    return doc


def test_alert_is_stored_and_sent_then_enriched():
    sink, coll, kafka = _sink(FakeWikidata())
    sink.write([ROW])
    doc = _stored(coll)
    assert (doc["topic"], doc["score"], doc["first_seen"]) == ("Tokyo", 8.5, "2026-12-02T10:00:00Z")
    assert (doc["topic_id"], doc["country"]) == ("Q1490", "Japan")
    topic, key, msg = kafka.sent[0]
    assert (topic, key, kafka.flushes) == ("alerts", "wikipedia|en|Tokyo", 1)
    assert msg["alert_id"] == doc["alert_id"] and msg["country"] is None  # Kafka copy is "filled later"


def test_alerts_are_delivered_even_when_wikidata_fails():
    sink, coll, kafka = _sink(FakeWikidata(fail=True))
    sink.write([ROW])                                   # must not raise
    doc = _stored(coll)
    assert doc["score"] == 8.5 and doc["country"] is None and doc["topic_id"] is None
    assert len(kafka.sent) == 1


def test_a_failed_lookup_pauses_enrichment_for_the_cooldown():
    clock, wd = {"t": 1000.0}, FakeWikidata(fail=True)
    sink, _, _ = _sink(wd, clock, cooldown=60)
    sink.write([ROW])
    assert wd.calls == 1
    clock["t"] += 30
    sink.write([ROW])
    assert wd.calls == 1                                # still cooling down: no new call
    clock["t"] += 31
    sink.write([ROW])
    assert wd.calls == 2                                # cooldown over: tries again


def test_re_emitted_windows_do_not_wipe_earlier_enrichment():
    wd = FakeWikidata()
    sink, coll, _ = _sink(wd)
    sink.write([ROW])
    assert _stored(coll)["country"] == "Japan"
    wd.fail = True                                      # later, Wikidata is down and the window grows
    sink.write([dict(ROW, event_count=12, score=11.5)])
    doc = _stored(coll)
    assert (doc["event_count"], doc["score"]) == (12, 11.5)   # the new numbers landed ...
    assert (doc["topic_id"], doc["country"]) == ("Q1490", "Japan")  # ... and the country survived


def test_no_wikidata_client_means_no_enrichment_and_no_extra_writes():
    sink, coll, _ = _sink(None)
    sink.write([ROW])
    assert coll.bulk_calls == 1 and _stored(coll)["country"] is None


def test_first_seen_is_the_earliest_window_of_the_topic():
    sink, coll, _ = _sink(None)
    sink.write([dict(ROW, window_start="2026-12-02T10:05:00Z", window_end="2026-12-02T10:20:00Z")])
    sink.write([ROW])                                   # an earlier window shows up later
    assert {d["first_seen"] for d in coll.docs.values()} == {"2026-12-02T10:00:00Z", "2026-12-02T10:05:00Z"}
    assert len(coll.docs) == 2


def test_empty_batch_does_nothing():
    sink, coll, kafka = _sink(FakeWikidata())
    sink.write([])
    assert coll.bulk_calls == 0 and kafka.sent == []


# --------------------------------------------------------------- backfill


class BackfillColl:
    """Just enough of a collection for streaming.enrich_alerts.backfill."""

    def __init__(self, docs):
        self.docs = docs

    @staticmethod
    def _matches(d, flt):
        return all(d.get(k) == v for k, v in flt.items() if k != "$or")

    def aggregate(self, pipeline):
        flt = pipeline[0]["$match"]
        ors = flt.get("$or", [{}])
        seen = {(d["lang"], d["topic"]) for d in self.docs
                if self._matches(d, flt) and any(self._matches(d, o) for o in ors)}
        return [{"_id": {"lang": lang, "topic": t}} for lang, t in seen]

    def update_many(self, flt, update):
        hits = [d for d in self.docs if self._matches(d, flt)]
        for d in hits:
            d.update(update["$set"])
        return type("R", (), {"modified_count": len(hits)})


def test_backfill_fills_only_missing_values_and_only_the_chosen_run():
    from streaming.enrich_alerts import backfill

    docs = [
        {"run_id": "live", "lang": "en", "topic": "Tokyo", "topic_id": None, "country": None},
        {"run_id": "live", "lang": "en", "topic": "Tokyo", "topic_id": None, "country": None},
        {"run_id": "live", "lang": "en", "topic": "Done", "topic_id": "Q9", "country": "Keep"},
        {"run_id": "other", "lang": "en", "topic": "Tokyo", "topic_id": None, "country": None},
    ]
    wd = FakeWikidata()
    assert backfill(BackfillColl(docs), wd, "live") == (1, 4)      # 1 topic; 2 docs x 2 fields
    assert [(d["topic_id"], d["country"]) for d in docs] == [
        ("Q1490", "Japan"), ("Q1490", "Japan"), ("Q9", "Keep"), (None, None)]
    assert wd.calls == 1
    assert backfill(BackfillColl(docs), wd, "live") == (0, 0)      # nothing left to do
    assert backfill(BackfillColl(docs), wd) == (1, 2)              # no run filter: the other run too
