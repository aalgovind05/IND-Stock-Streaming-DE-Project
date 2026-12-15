"""Synthetic checks without importing the credential-loading producer."""
import ast
from collections import defaultdict
import json
import logging
from pathlib import Path
from types import SimpleNamespace

import pytest


def load_function(name, **bindings):
    path = Path(__file__).resolve().parents[1] / "Producer" / "producer.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    namespace = dict(bindings)
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), namespace)
    return namespace[name]


def test_event_prices_timestamps_and_volume():
    build = load_function("build_event", token_to_symbol={"101": "SYNTHETIC"},
                          time=SimpleNamespace(time=lambda: 2.5))
    event = build({"token": "101", "last_traded_price": 12345,
                   "exchange_timestamp": 1000, "volume_trade_for_the_day": 77})
    assert event["symbol"] == "SYNTHETIC"
    assert event["ltp_paise"] == 12345
    assert event["exchange_ts_ms"] == 1000
    assert event["ingest_ts_ms"] == 2500
    assert event["volume_day"] == 77


def test_missing_token_and_unknown_symbol():
    build = load_function("build_event", token_to_symbol={},
                          time=SimpleNamespace(time=lambda: 0))
    assert build({}) is None
    assert build({"token": "999"})["symbol"] is None


@pytest.mark.parametrize("failures,sent,dropped", [(0, 2, 0), (2, 2, 0), (3, 0, 2)])
def test_send_retry_and_exhaustion(failures, sent, dropped):
    stats = {"sent": 0, "dropped_send": 0}

    class Producer:
        attempts = 0

        def __init__(self):
            self.keys = []

        def create_batch(self, partition_key):
            self.keys.append(partition_key)
            return SimpleNamespace(add=lambda payload: None)

        def send_batch(self, batch):
            self.attempts += 1
            if self.attempts <= failures:
                raise RuntimeError("synthetic failure")

    flush = load_function("flush", EventHubProducerClient=Producer, defaultdict=defaultdict,
                          PARTITION_BUCKETS=8, EventData=lambda body: json.loads(body),
                          json=json, stats=stats, log=logging.getLogger("test"),
                          time=SimpleNamespace(sleep=lambda delay: None))
    producer = Producer()
    flush(producer, [{"token": "101"}, {"token": "109"}])
    assert stats == {"sent": sent, "dropped_send": dropped}
    assert producer.attempts == min(failures + 1, 3)
    assert set(producer.keys) == {"5"}
