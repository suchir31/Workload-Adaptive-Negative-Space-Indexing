"""Run with: python -m examples.demo"""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import Counter

import pyarrow as pa
import pyarrow.parquet as pq

from certskip import Interval, Region, Workload, build_index, execute


def main():
    with TemporaryDirectory() as directory:
        path = Path(directory) / "sales.parquet"
        pq.write_table(pa.table({
            "country": ["USA", "USA", "India", "India", "USA", "India"],
            "product": ["Laptop", "Phone", "Phone", "Laptop", "Phone", "Phone"],
        }), path, row_group_size=3)
        query = Region.of(country=Interval.eq("India"), product=Interval.eq("Laptop"))
        workload = Workload()
        workload.observe(query, frequency=100)
        index = build_index([path], workload, memory_budget=10 * 1024 * 1024)
        baseline = execute([path], query)
        result = execute([path], query, index)
        rows = lambda table: Counter(tuple(row[name] for name in table.column_names)
                                     for row in table.to_pylist())
        assert rows(result.table) == rows(baseline.table)
        assert result.table.to_pylist() == [{"country": "India", "product": "Laptop"}]
        assert baseline.stats.row_groups_read == 2
        assert result.stats.row_groups_read == 1
        assert result.stats.row_groups_skipped_by_certificates == 1
        assert index.memory_bytes <= 10 * 1024 * 1024
        print("Results:", result.table.to_pylist())
        print("Certificates:", len(index), "Resident index bytes:", index.memory_bytes)
        print("Baseline:", baseline.stats)
        print("CertSkip:", result.stats)
        print("PASS: identical rows; one verified empty row group skipped.")


if __name__ == "__main__":
    main()
