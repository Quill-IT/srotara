"""Small generated-client companion for correlated Srotara query batches."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import sys
from typing import Optional

GENERATED = Path(__file__).resolve().parent / "generated"
sys.path.insert(0, str(GENERATED))

from srotara.v1 import srotara_pb2, srotara_pb2_grpc  # noqa: E402


@dataclass
class BatchQueryOutcome:
    """One completed query reconstructed from correlated response chunks."""

    query_id: str
    deduplication_key: str
    query_fingerprint: bytes
    documents: list[bytes] = field(default_factory=list)
    explain: Optional[srotara_pb2.QueryExplain] = None
    next_cursor: str = ""
    error: Optional[srotara_pb2.ErrorDetail] = None
    chunks: int = 0
    completed: bool = False


def execute_query_batch_map(
    stub: srotara_pb2_grpc.QueryServiceStub,
    request: srotara_pb2.ExecuteQueryBatchRequest,
    *,
    timeout: Optional[float] = None,
) -> dict[str, BatchQueryOutcome]:
    """Execute one server-streamed batch and return a validated query-ID map."""

    expected = {item.query_id for item in request.queries}
    if len(expected) != len(request.queries):
        raise ValueError("query IDs must be unique")
    outcomes: dict[str, BatchQueryOutcome] = {}
    for message in stub.ExecuteQueryBatch(request, timeout=timeout):
        if message.query_id not in expected:
            raise RuntimeError(f"unexpected query ID {message.query_id!r}")
        outcome = outcomes.setdefault(
            message.query_id,
            BatchQueryOutcome(
                query_id=message.query_id,
                deduplication_key=message.deduplication_key,
                query_fingerprint=bytes(message.query_fingerprint),
            ),
        )
        if outcome.completed or message.chunk_sequence != outcome.chunks:
            raise RuntimeError(f"invalid chunk sequence for {message.query_id!r}")
        if (
            outcome.deduplication_key != message.deduplication_key
            or outcome.query_fingerprint != bytes(message.query_fingerprint)
        ):
            raise RuntimeError(f"deduplication metadata changed for {message.query_id!r}")
        outcome.chunks += 1
        if message.HasField("error"):
            outcome.error = message.error
        if message.HasField("response"):
            outcome.documents.extend(message.response.documents)
            if message.response.HasField("explain"):
                outcome.explain = message.response.explain
            outcome.next_cursor = message.response.next_cursor
        outcome.completed = message.completed
    missing = expected.difference(outcomes)
    incomplete = {key for key, value in outcomes.items() if not value.completed}
    if missing or incomplete:
        raise RuntimeError(
            f"incomplete batch stream missing={sorted(missing)} "
            f"incomplete={sorted(incomplete)}"
        )
    return outcomes

