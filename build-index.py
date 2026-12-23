"""Build the per-UUID JSON and CSV indexes from index.db."""

import csv
import json
import shutil
import sqlite3
from contextlib import closing
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory


def add_file_urls(uuid, records):
    # A duplicate can appear before its original in the archive.
    originals = {
        row["file_md5"]: row["file_name"]
        for row in records
        if row["file_duplicate"] == 0
    }
    base_url = f"https://archive.org/download/cc19da_{uuid}/cc19da_{uuid}.zip/"
    for row in records:
        md5 = row["file_md5"]
        if md5 is None or originals.get(md5) is None:
            raise ValueError(f"{uuid}: no original file for {row['file_name']}")
        row["file_url"] = base_url + originals[md5]

    original_count = sum(row["file_duplicate"] == 0 for row in records)
    if len({row["file_url"] for row in records}) != original_count:
        raise ValueError(f"{uuid}: original files must have distinct URLs")


def build_index(conn, output):
    (output / "json").mkdir()
    (output / "csv").mkdir()
    conn.row_factory = sqlite3.Row
    total = conn.execute("SELECT COUNT(DISTINCT uuid) FROM archive").fetchone()[0]
    rows = conn.execute("""
        SELECT uuid, file_name, file_timestamp, file_date, file_duplicate,
               file_md5, file_size
        FROM archive
        ORDER BY uuid
    """)

    groups = groupby(rows, key=lambda row: row["uuid"])
    for i, (uuid, group) in enumerate(groups, start=1):
        if not uuid or Path(uuid).name != uuid:
            raise ValueError(f"Invalid UUID for output file: {uuid!r}")
        records = [dict(row) for row in group]
        add_file_urls(uuid, records)

        with (output / "json" / f"{uuid}.json").open("w", encoding="utf-8") as f:
            json.dump(records, f, separators=(",", ":"))
        with (output / "csv" / f"{uuid}.csv").open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=records[0].keys(), lineterminator="\n")
            writer.writeheader()
            writer.writerows(records)

        if i % 25 == 0:
            print(f"Processed {i} of {total} tables")


def main():
    # Replace the existing index only after all records have been validated and written.
    output = Path("uuid")
    with TemporaryDirectory(dir=".") as tmp:
        staged = Path(tmp) / "uuid"
        staged.mkdir()
        with closing(sqlite3.connect("file:index.db?mode=ro", uri=True)) as conn:
            build_index(conn, staged)
        if output.exists():
            shutil.rmtree(output)
        staged.rename(output)


if __name__ == "__main__":
    main()
