# Covid19CanadaArchive-index

Index for the [Data Explorer](https://ccodwg.github.io/Covid19CanadaArchive-data-explorer/) of the [Canadian COVID-19 Data Archive](https://github.com/ccodwg/Covid19CanadaArchive).

## Rebuild the index

Save [index.db](https://archive.org/download/cc19da_ops/index.db) in the repository root and run `python3 build-index.py` from that directory. The script uses only the Python standard library.

A successful build replaces `uuid/` with one JSON file in `uuid/json/` and one CSV file in `uuid/csv/` per dataset. Duplicate files link to the original file in the same dataset.
