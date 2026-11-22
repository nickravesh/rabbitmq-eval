"""In-memory array-based columnar logging and Parquet output serialization."""

from __future__ import annotations

import array
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

OUTCOME_ACKED = 1
OUTCOME_NACKED = 2
OUTCOME_UNKNOWN = 3
OUTCOME_UNCONFIRMED = 4
OUTCOME_RETURNED = 5


class PublishLog:
    """In-memory log for publisher message records flushed to Parquet."""

    def __init__(self) -> None:
        self.seq = array.array("Q")  # uint64
        self.producer_id = array.array("H")  # uint16
        self.t_intended_ns = array.array("q")  # int64
        self.t_send_ns = array.array("q")  # int64
        self.t_confirm_ns = array.array("q")  # int64
        self.outcome = array.array("B")  # uint8

    def append(
        self,
        seq: int,
        *args: int,
        producer_id: int | None = None,
        t_intended_ns: int | None = None,
        t_send_ns: int | None = None,
        t_confirm_ns: int | None = None,
        outcome: int | None = None,
        **kwargs: Any,
    ) -> None:
        if args:
            if len(args) == 4:
                # 5-arg form: append(seq, t_intended_ns, t_send_ns, t_confirm_ns, outcome)
                _pid = producer_id if producer_id is not None else kwargs.get("producer_id", 0)
                _t_int, _t_snd, _t_cnf, _out = args
            elif len(args) >= 5:
                # 6-arg form: append(seq, producer_id, t_intended_ns, t_send_ns, t_confirm_ns, outcome)
                _pid, _t_int, _t_snd, _t_cnf, _out = args[:5]
            else:
                _pid = producer_id or 0
                _t_int = args[0] if len(args) > 0 else (t_intended_ns or 0)
                _t_snd = args[1] if len(args) > 1 else (t_send_ns or 0)
                _t_cnf = args[2] if len(args) > 2 else (t_confirm_ns or 0)
                _out = outcome or 0
        else:
            _pid = producer_id if producer_id is not None else kwargs.get("producer_id", 0)
            _t_int = t_intended_ns if t_intended_ns is not None else kwargs.get("t_intended_ns", 0)
            _t_snd = t_send_ns if t_send_ns is not None else kwargs.get("t_send_ns", 0)
            _t_cnf = t_confirm_ns if t_confirm_ns is not None else kwargs.get("t_confirm_ns", 0)
            _out = outcome if outcome is not None else kwargs.get("outcome", 0)

        self.seq.append(seq)
        self.producer_id.append(_pid)
        self.t_intended_ns.append(_t_int)
        self.t_send_ns.append(_t_snd)
        self.t_confirm_ns.append(_t_cnf)
        self.outcome.append(_out)

    def __len__(self) -> int:
        return len(self.seq)

    def flush_parquet(self, path: Path | str, compression: str = "zstd") -> None:
        """Write array buffers to Parquet file with zstd compression."""
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)

        schema = pa.schema([
            ("seq", pa.uint64()),
            ("producer_id", pa.uint16()),
            ("t_intended_ns", pa.int64()),
            ("t_send_ns", pa.int64()),
            ("t_confirm_ns", pa.int64()),
            ("outcome", pa.uint8()),
        ])

        table = pa.Table.from_arrays(
            [
                pa.array(self.seq, type=pa.uint64()),
                pa.array(self.producer_id, type=pa.uint16()),
                pa.array(self.t_intended_ns, type=pa.int64()),
                pa.array(self.t_send_ns, type=pa.int64()),
                pa.array(self.t_confirm_ns, type=pa.int64()),
                pa.array(self.outcome, type=pa.uint8()),
            ],
            schema=schema,
        )
        pq.write_table(table, p, compression=compression)

    to_parquet = flush_parquet


class DeliveryLog:
    """In-memory log for consumer delivery records flushed to Parquet."""

    def __init__(self) -> None:
        self.consumer_id = array.array("H")  # uint16
        self.producer_id = array.array("H")  # uint16
        self.seq = array.array("Q")  # uint64
        self.t_send_ns = array.array("q")  # int64
        self.t_recv_ns = array.array("q")  # int64
        self.redelivered = array.array("B")  # uint8: 0=False, 1=True

    def append(
        self,
        consumer_id: int,
        producer_id: int,
        seq: int,
        t_send_ns: int,
        t_recv_ns: int,
        redelivered: bool = False,
    ) -> None:
        self.consumer_id.append(consumer_id)
        self.producer_id.append(producer_id)
        self.seq.append(seq)
        self.t_send_ns.append(t_send_ns)
        self.t_recv_ns.append(t_recv_ns)
        self.redelivered.append(1 if redelivered else 0)

    def __len__(self) -> int:
        return len(self.seq)

    def flush_parquet(self, path: Path | str, compression: str = "zstd") -> None:
        """Write array buffers to Parquet file with zstd compression."""
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)

        schema = pa.schema([
            ("consumer_id", pa.uint16()),
            ("producer_id", pa.uint16()),
            ("seq", pa.uint64()),
            ("t_send_ns", pa.int64()),
            ("t_recv_ns", pa.int64()),
            ("redelivered", pa.bool_()),
        ])

        table = pa.Table.from_arrays(
            [
                pa.array(self.consumer_id, type=pa.uint16()),
                pa.array(self.producer_id, type=pa.uint16()),
                pa.array(self.seq, type=pa.uint64()),
                pa.array(self.t_send_ns, type=pa.int64()),
                pa.array(self.t_recv_ns, type=pa.int64()),
                pc.cast(pa.array(self.redelivered, type=pa.uint8()), pa.bool_()),
            ],
            schema=schema,
        )
        pq.write_table(table, p, compression=compression)

    to_parquet = flush_parquet
