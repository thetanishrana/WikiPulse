import json
from pathlib import Path

from common.config import load_config
from common.schema import hash_user
from ingest.wikipedia import to_text_event

FIXTURE = Path(__file__).parent / "fixtures" / "recentchange.jsonl"
INGEST = "2026-11-01T12:00:30Z"


def _events():
    cfg = load_config()
    raws = [json.loads(line) for line in FIXTURE.read_text().splitlines()]
    return [to_text_event(r, salt="s", ingest_time=INGEST, cfg=cfg) for r in raws]


def test_filters_keep_only_article_edits_and_new_in_configured_languages():
    kept = [e for e in _events() if e is not None]
    assert [e.event_id for e in kept] == ["aaaaaaaa-0001", "aaaaaaaa-0002", "aaaaaaaa-0003"]


def test_edit_mapping():
    e = _events()[0]
    assert (e.source, e.lang, e.topic, e.action) == ("wikipedia", "en", "2026 Example Earthquake", "edit")
    assert e.size_delta == 600
    assert e.event_time.endswith("Z") and e.user == hash_user("Alice", "s") and e.user != "Alice"
    assert e.kafka_key() == "wikipedia|en|2026 Example Earthquake"


def test_new_page_and_bot_flag():
    new, bot = _events()[1], _events()[2]
    assert new.action == "new" and new.size_delta == 1200 and new.lang == "fr"
    assert bot.is_bot is True


# ---- collector logic (no network, no Kafka)

from ingest.wikipedia import handle_message, parse_sse


class ListSink:
    def __init__(self):
        self.sent = []

    def send(self, topic, key, value):
        self.sent.append((topic, key, value))


def test_parse_sse_ids_comments_and_multiline_data():
    lines = [":ok", "", "event: message", 'id: [{"offset":1}]', "data: {\"a\":", "data: 1}", "",
             "data: second", ""]
    assert list(parse_sse(lines)) == [('[{"offset":1}]', '{"a":\n1}'), ('[{"offset":1}]', "second")]


def test_handle_message_routes_kept_events_and_skips_the_rest():
    cfg = load_config()
    sink = ListSink()
    results = [
        handle_message(line, sink=sink, salt="s", cfg=cfg)
        for line in FIXTURE.read_text().splitlines()
    ] + [handle_message("{not json", sink=sink, salt="s", cfg=cfg)]
    assert results == [True, True, True, False, False, False, False]
    topics = [t for t, _, _ in sink.sent]
    assert topics == ["raw.wikipedia", "events.text"] * 3
    _, key, value = sink.sent[1]
    assert key == "wikipedia|en|2026 Example Earthquake"
    assert json.loads(value)["user"] != "Alice"
