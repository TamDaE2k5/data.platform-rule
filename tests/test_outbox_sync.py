"""Offline unit tests for OutboxSyncWorker retry, partial outage, and inconsistency window tracking."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from benchmarks.metrics import compute_inconsistency_window_ms
from pipeline.sync_polyglot import OutboxRow, OutboxSyncWorker


@dataclass
class FakeEventState:
    row: OutboxRow
    status: dict[str, str] = field(default_factory=lambda: {"opensearch": "PENDING", "qdrant": "PENDING"})
    synced_at: dict[str, datetime | None] = field(default_factory=lambda: {"opensearch": None, "qdrant": None})
    attempts: dict[str, int] = field(default_factory=lambda: {"opensearch": 0, "qdrant": 0})
    errors: dict[str, str | None] = field(default_factory=lambda: {"opensearch": None, "qdrant": None})


class InMemoryOutboxStore:
    def __init__(self, rows: list[OutboxRow]) -> None:
        self.items = {r.event_id: FakeEventState(row=r) for r in rows}

    def fetch_pending(self, sink: str, limit: int = 100, max_attempts: int = 5) -> list[OutboxRow]:
        out = []
        for st in sorted(self.items.values(), key=lambda x: x.row.event_id):
            if st.status[sink] in {"PENDING", "FAILED"} and st.attempts[sink] < max_attempts:
                out.append(st.row)
            if len(out) >= limit:
                break
        return out

    def mark_synced(self, sink: str, event_id: int, synced_at: datetime) -> None:
        st = self.items[event_id]
        st.status[sink] = "SYNCED"
        st.synced_at[sink] = synced_at
        st.attempts[sink] += 1
        st.errors[sink] = None

    def mark_failed(self, sink: str, event_id: int, error: str) -> None:
        st = self.items[event_id]
        st.status[sink] = "FAILED"
        st.attempts[sink] += 1
        st.errors[sink] = error


class FakeSink:
    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.applied: dict[int, OutboxRow] = {}

    def apply_event(self, event: OutboxRow) -> None:
        if self.fail:
            raise RuntimeError("sink unavailable")
        self.applied[event.event_id] = event


def test_partial_outage_retry_and_zero_event_loss():
    rows = [
        OutboxRow(event_id=1, aggregate_type="UNIT_VERSION", aggregate_id=101, event_type="UPSERT_VERSION", payload={"version_id": 101}),
        OutboxRow(event_id=2, aggregate_type="UNIT_VERSION", aggregate_id=102, event_type="CLOSE_VERSION", payload={"version_id": 102}),
    ]
    store = InMemoryOutboxStore(rows)
    os_sink = FakeSink(fail=False)
    qd_sink = FakeSink(fail=True)  # Simulate Qdrant outage

    worker = OutboxSyncWorker(store=store, opensearch_sink=os_sink, qdrant_sink=qd_sink, max_attempts=3)
    res_os = worker.sync_sink_batch("opensearch")
    res_qd_fail = worker.sync_sink_batch("qdrant")

    assert res_os.synced == 2 and res_os.failed == 0
    assert res_qd_fail.synced == 0 and res_qd_fail.failed == 2
    assert store.items[1].status["opensearch"] == "SYNCED"
    assert store.items[1].status["qdrant"] == "FAILED"

    # Qdrant recovers -> replay succeeds with zero lost events and measurable lag
    qd_sink.fail = False
    res_qd_ok = worker.sync_sink_batch("qdrant", per_event_delay_sec=0.005)
    assert res_qd_ok.synced == 2 and res_qd_ok.failed == 0
    assert set(os_sink.applied.keys()) == {1, 2}
    assert set(qd_sink.applied.keys()) == {1, 2}

    window_ms = compute_inconsistency_window_ms(
        store.items[1].synced_at["opensearch"],
        store.items[1].synced_at["qdrant"],
    )
    assert window_ms is not None and window_ms > 0.0
