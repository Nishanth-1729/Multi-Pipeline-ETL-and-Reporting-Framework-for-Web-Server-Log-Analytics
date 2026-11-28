"""
Batching of the raw input.

The raw .gz files are decompressed while streaming and cut into batches of N records
(lines). Lines are passed on byte-for-byte: no trimming, filtering or re-encoding.
Batch IDs start at 1 and increase sequentially; the last batch may be smaller.
"""
from __future__ import annotations

import gzip
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator


@dataclass
class BatchInfo:
    batch_id: int
    record_count: int


def batch_name(batch_id: int) -> str:
    return f"batch_{batch_id:05d}"


def iter_raw_batches(files: list[Path], batch_size: int, limit: int | None = None
                     ) -> Iterator[tuple[int, list[bytes]]]:
    """Yields (batch_id, [raw line bytes without the trailing newline]) across all files."""
    if batch_size < 1:
        raise ValueError("batch size must be >= 1")
    batch: list[bytes] = []
    batch_id = 0
    seen = 0
    for path in files:
        opener = gzip.open if path.suffix == ".gz" else open
        with opener(path, "rb") as fh:
            for raw in fh:
                if limit is not None and seen >= limit:
                    break
                batch.append(raw[:-1] if raw.endswith(b"\n") else raw)
                seen += 1
                if len(batch) == batch_size:
                    batch_id += 1
                    yield batch_id, batch
                    batch = []
        if limit is not None and seen >= limit:
            break
    if batch:                       # final, possibly smaller, batch
        batch_id += 1
        yield batch_id, batch


def stage_batches_to_dir(files: list[Path], batch_size: int, out_dir: Path,
                         limit: int | None = None) -> list[BatchInfo]:
    """Writes every batch unchanged to out_dir/batch_NNNNN (one record per line)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    infos: list[BatchInfo] = []
    for batch_id, lines in iter_raw_batches(files, batch_size, limit):
        with open(out_dir / batch_name(batch_id), "wb") as out:
            out.write(b"\n".join(lines))
            out.write(b"\n")
        infos.append(BatchInfo(batch_id, len(lines)))
    return infos
