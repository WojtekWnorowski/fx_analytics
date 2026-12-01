"""Backfill surowych tabel NBP do plików JSON (warstwa raw).

Układ plików (partycjonowanie w stylu Hive, łatwe do wczytania w Sparku):
    data/raw/table=A/year=2024/2024-01-01_2024-03-29.json

Uruchomienie:
    python -m ingest.backfill --tables A C
    python -m ingest.backfill --tables A --start 2024-01-01 --end 2024-12-31
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import tempfile
import time
from datetime import date, timedelta
from pathlib import Path

from ingest.nbp_client import FIRST_AVAILABLE_DATE, chunk_date_range, fetch_tables

log = logging.getLogger("backfill")


def chunk_path(out_dir: Path, table: str, start: date, end: date) -> Path:
    return out_dir / f"table={table}" / f"year={start.year}" / f"{start.isoformat()}_{end.isoformat()}.json"


def write_json_atomic(path: Path, data: list[dict]) -> None:
    """Zapis przez plik tymczasowy, żeby przerwany zapis nie zostawił uszkodzonego pliku."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.remove(tmp)
        raise


def should_skip(path: Path, chunk_end: date, today: date, force: bool) -> bool:
    """Pomijamy istniejące pliki, ale kawałki sięgające dziś są niekompletne i pobieramy je ponownie."""
    if force or not path.exists():
        return False
    return chunk_end < today - timedelta(days=1)


def backfill(tables: list[str], start: date, end: date, out_dir: Path, force: bool = False, pause: float = 0.2) -> None:
    today = date.today()
    for table in tables:
        for chunk_start, chunk_end in chunk_date_range(start, end):
            path = chunk_path(out_dir, table, chunk_start, chunk_end)
            if should_skip(path, chunk_end, today, force):
                log.info("skip %s", path)
                continue
            data = fetch_tables(table, chunk_start, chunk_end)
            write_json_atomic(path, data)
            log.info("saved %s (%d tables)", path, len(data))
            time.sleep(pause)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--tables", nargs="+", default=["A", "C"], choices=["A", "B", "C"])
    parser.add_argument("--start", type=date.fromisoformat, default=FIRST_AVAILABLE_DATE)
    parser.add_argument("--end", type=date.fromisoformat, default=date.today())
    parser.add_argument("--out", type=Path, default=Path("data/raw"))
    parser.add_argument("--force", action="store_true", help="pobierz ponownie także istniejące kawałki")
    parser.add_argument("--pause", type=float, default=0.2, help="przerwa między zapytaniami (s)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    backfill(args.tables, args.start, args.end, args.out, args.force, args.pause)


if __name__ == "__main__":
    main()
