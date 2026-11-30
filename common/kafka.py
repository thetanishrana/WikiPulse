"""Kafka producer wrapper shared by the collector, replayer and alert sink."""
from __future__ import annotations

from typing import Protocol


class Sink(Protocol):
    def send(self, topic: str, key: str | None, value: str) -> None: ...


class KafkaSink:
    def __init__(self, bootstrap_servers: str) -> None:
        from confluent_kafka import Producer

        self._producer = Producer({"bootstrap.servers": bootstrap_servers, "linger.ms": 50})

    def send(self, topic: str, key: str | None, value: str) -> None:
        while True:
            try:
                self._producer.produce(topic, key=key, value=value.encode("utf-8"))
                break
            except BufferError:  # local queue full (fast replays): let it drain, then retry
                self._producer.poll(1.0)
        self._producer.poll(0)

    def flush(self) -> None:
        self._producer.flush(30)
