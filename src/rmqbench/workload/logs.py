"""In-memory array-based columnar logging and Parquet output serialization."""

from __future__ import annotations

import array
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq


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
        producer_id: int,
        t_intended_ns: int,
        t_send_ns: int,
        t_confirm_ns: int,
        outcome: int,
    ) -> None:
        self.seq.append(seq)
        self.producer_id.append(producer_id)
        self.t_intended_ns.append(t_intended_ns)
        self.t_send_ns.append(t_send_ns)
        self.t_confirm_ns.append(t_confirm_ns)
        self.outcome.append(outcome)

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


class DeliveryLog:
    """In-memory log for consumer delivery records flushed to Parquet."""

    def __init__(self) -> None:
        self.consumer_id = array.array("H")  # uint16
        self.producer_id = array.array("H")  # uint16
        self.seq = array.array("Q")  # uint64
        self.t_send_ns = array.array("q")  # int64
        self.t_recv_ns = array.array("q")  # int64
        self.redelivered: list[bool] = []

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
        self.redelivered.append(bool(redelivered))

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
                pa.array(self.redelivered, type=pa.bool_()),
            ],
            schema=schema,
        )
        pq.write_table(table, p, compression=compression)
