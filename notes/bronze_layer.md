# Bronze Layer — Progress Notes

Notebook: `src/notebooks/01_bronze_ingestion.ipynb`
Dataset: Olist e-commerce CSVs in `data/` (`data/sales.csv` is only a test file).
Approach: Spark SQL (`spark.sql(...)`), not DataFrame methods.

## What bronze is

Land raw data **as-is**: no cleaning, no dropping, no type fixing. Only add audit columns.
Bronze is the replayable copy of the source; cleaning happens in **silver**.

## Done so far

1. **Spark session** — `appName`, `timeZone = UTC`, `warehouse.dir = D:\Apache-Spark\lakehouse`.
2. **Raw temp views** — one per CSV, all columns read as strings (no `inferSchema`):
   ```sql
   CREATE OR REPLACE TEMPORARY VIEW raw_<name>
   USING csv
   OPTIONS (path '<path>', header 'true')
   ```
   - `raw_order_reviews` also needs `multiLine 'true', escape '"'` (comments contain newlines/quotes).
   - Views stored in a `queries` dict (view name → SQL string) and run in a loop.
3. **Checks** — `SELECT * LIMIT 5`, `DESCRIBE`, `COUNT(*)` per view.

## Concepts learned

| Concept | Key point |
|---|---|
| `local[*]` | Run on all local CPU cores (default locally). |
| Partition | A chunk of rows; one task per partition, one core runs one task at a time. |
| Read partitions | Decided by file size (~128 MB each). |
| `shuffle.partitions` | Number of chunks after `GROUP BY`/`JOIN`/`DISTINCT` (default 200). Rule: 2–4× cores. |
| Data skew | Uneven rows per partition → one slow core. |
| Temp view | Just a name over the file; stores nothing; gone when session ends. |
| `spark.sql()` | One statement per call. |
| `DESCRIBE` vs `summary()` | `DESCRIBE` = schema only. Stats: `spark.sql("SELECT * FROM t").summary().show()`. |
| Stats on strings | min/max sort alphabetically, mean is null → real stats belong in silver. |

## Deferred to silver

- Duplicates: full-row (`SELECT DISTINCT *`, `GROUP BY ALL HAVING COUNT(*) > 1`)
  and duplicate keys (`GROUP BY id HAVING COUNT(*) > 1`). Remove with `ROW_NUMBER() OVER (PARTITION BY ...)`.
- Casting types, nulls, invalid values.

## Next steps (bronze write)

1. Add `.enableHiveSupport()` to the session so table names survive restarts → restart kernel.
2. For each raw view (two `spark.sql` calls; Parquet tables don't support `CREATE OR REPLACE`):
   ```sql
   DROP TABLE IF EXISTS bronze_<name>
   ```
   ```sql
   CREATE TABLE bronze_<name>
   USING parquet
   AS SELECT *,
             current_timestamp() AS _ingested_at,
             _metadata.file_path AS _source_file
   FROM raw_<name>
   ```
   Loop: `name.replace("raw_", "bronze_")`.
3. Verify: row counts match raw vs bronze, `SHOW TABLES`, Parquet folders in `lakehouse/`.
4. If the write fails with `HADOOP_HOME`/`winutils` → need `winutils.exe` + `hadoop.dll` (Windows only).

Later: append vs full reload, idempotency, partitioning by `_ingest_date`.


session id session_01AnnhEvp7kQPQizUnwu5qz2