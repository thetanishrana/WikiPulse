"""Alert output: Kafka `alerts` topic and MongoDB `wikipulse.alerts` (docs/CONTRACTS.md section 4)."""
from __future__ import annotations

import json
import logging
from collections import defaultdict
from typing import Any

log = logging.getLogger("streaming.sinks")


def make_alert_docs(
    rows: list[dict[str, Any]], run_id: str, earliest_known: dict[tuple[str, str, str], str]
) -> list[dict[str, Any]]:
    """Turn scored rows into Alert documents.

    `first_seen` is the earliest window_start this topic alerted in this run: the earliest of the
    already-stored one (`earliest_known`) and this batch's rows.
    """
    first: dict[tuple[str, str, str], str] = dict(earliest_known)
    for r in rows:
        k = (r["source"], r["lang"], r["topic"])
        first[k] = min(first.get(k, r["window_start"]), r["window_start"])
    docs = []
    for r in rows:
        k = (r["source"], r["lang"], r["topic"])
        docs.append(
            {
                "alert_id": f"{r['source']}|{r['lang']}|{r['topic']}|{r['window_start']}",
                "run_id": run_id,
                "source": r["source"],
                "lang": r["lang"],
                "topic": r["topic"],
                "topic_id": None,
                "window_start": r["window_start"],
                "window_end": r["window_end"],
                "event_count": int(r["event_count"]),
                "unique_users": int(r["unique_users"]),
                "baseline_mean": float(r["baseline_mean"]),
                "baseline_std": float(r["baseline_std"]),
                "score": float(r["score"]),
                "first_seen": first[k],
                "country": None,
            }
        )
    return docs


def enrich_docs(docs: list[dict[str, Any]], client: Any) -> None:
    """Fill topic_id and country in place from Wikidata (cached). Values already set are kept."""
    by_lang: dict[str, list[str]] = defaultdict(list)
    for d in docs:
        if d["topic_id"] is None or d["country"] is None:
            by_lang[d["lang"]].append(d["topic"])
    for lang, titles in by_lang.items():
        info = client.lookup_many(lang, titles)
        for d in docs:
            if d["lang"] == lang and d["topic"] in info:
                d["topic_id"] = d["topic_id"] or info[d["topic"]].topic_id
                d["country"] = d["country"] or info[d["topic"]].country


def _make_wikidata_client(cfg: dict[str, Any], db: Any) -> Any | None:
    """A cached Wikidata client, or None if disabled or unusable (alerts must never depend on it)."""
    if not cfg["wikidata"]["enabled"]:
        return None
    try:
        from common.config import get_user_agent
        from common.wikidata import MongoCache, WikidataClient

        return WikidataClient(cfg, get_user_agent(cfg), cache=MongoCache(db[cfg["wikidata"]["cache_collection"]]))
    except RuntimeError as exc:  # e.g. no contact email in the environment
        log.warning("Wikidata enrichment disabled: %s", exc)
        return None


class AlertSink:
    def __init__(self, cfg: dict[str, Any], run_id: str, *, enrich: bool = True) -> None:
        from pymongo import MongoClient

        from common.kafka import KafkaSink

        self.run_id = run_id
        self.topic = cfg["kafka"]["topics"]["alerts"]
        self.kafka = KafkaSink(cfg["kafka"]["bootstrap_servers"])
        self.client = MongoClient(cfg["mongo"]["uri"])
        self.coll = self.client[cfg["mongo"]["database"]][cfg["mongo"]["alerts_collection"]]
        self.wikidata = _make_wikidata_client(cfg, self.client[cfg["mongo"]["database"]]) if enrich else None

    def _earliest_known(self, rows: list[dict[str, Any]]) -> dict[tuple[str, str, str], str]:
        out: dict[tuple[str, str, str], str] = {}
        for src, lang, topic in {(r["source"], r["lang"], r["topic"]) for r in rows}:
            doc = self.coll.find_one(
                {"run_id": self.run_id, "source": src, "lang": lang, "topic": topic},
                sort=[("first_seen", 1)],
                projection={"first_seen": 1},
            )
            if doc:
                out[(src, lang, topic)] = doc["first_seen"]
        return out

    def write(self, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        from pymongo import UpdateOne

        docs = make_alert_docs(rows, self.run_id, self._earliest_known(rows))
        if self.wikidata is not None:
            try:
                enrich_docs(docs, self.wikidata)
            except (OSError, RuntimeError, ValueError, KeyError) as exc:  # network, API or parse trouble
                log.warning("Wikidata enrichment skipped for this batch: %s", exc)
        self.coll.bulk_write(
            [UpdateOne({"run_id": d["run_id"], "alert_id": d["alert_id"]}, {"$set": d}, upsert=True)
             for d in docs]
        )
        for d in docs:
            self.kafka.send(self.topic, f"{d['source']}|{d['lang']}|{d['topic']}", json.dumps(d))
        self.kafka.flush()

    def close(self) -> None:
        self.client.close()
