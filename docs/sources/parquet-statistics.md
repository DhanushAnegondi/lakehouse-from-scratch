# Parquet column statistics and truncated min/max

- URLs:
  - https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift (struct `Statistics`; master, last commit 68cd231f60, 2026-12-04)
  - https://github.com/apache/parquet-format/blob/master/PageIndex.md
  - https://arrow.apache.org/docs/python/generated/pyarrow.parquet.Statistics.html (checked; see unverified)
- Retrieved: 2026-12-09

## Quotes
parquet.thrift, `min_value` / `max_value`:
> "These may be the actual minimum and maximum values found on a page or column chunk, but can also be (more compact) values that do not exist on a page or column chunk."

parquet.thrift, example:
> "instead of storing "Blart Versenwald III", a writer may set min_value="B", max_value="C"."

parquet.thrift, exactness flag:
> "If true, max_value is the actual maximum value for a column"

PageIndex.md:
> "This allows writers to truncate large values and writers should use this to enforce some reasonable bound on the size of the index structures."

## Findings
- `Statistics` has `min_value`/`max_value` (preferred), deprecated `min`/`max`, `null_count`, `distinct_count`, `is_min_value_exact`, `is_max_value_exact`, and NaN count. All fields optional. Bounds follow the column's ColumnOrder.
- A max_value is only an upper bound, not necessarily a value in the data, when `is_max_value_exact` is false or absent. For a truncated byte string, the writer must still produce a valid value that is >= every value (e.g. "Blart..." becomes "C"), so lakelog must treat max as "<= bound", and prune only when bound < query value, never conclude presence from it.
- `null_count`: readers MUST NOT assume zero when absent.
- Unverified: PyArrow-specific truncation behavior and its option names. The PyArrow `Statistics` doc page I fetched shows no truncation or exactness text (the grep for "exact" and "truncat" found nothing), and the `write_table` page lists `write_statistics` only. The PyArrow C++ header on GitHub shows a `max_statistics_size` default of 4096 bytes, but that is source code, not documentation, so not relied on. The parquet.apache.org statistics docs URL I tried returned 404.
- The spec text does not use the word "truncate" in `Statistics` itself; the truncation rationale is in PageIndex.md for ColumnIndex bounds, and the `Statistics` comment describes compact bounds.

## What lakelog does with this
lakelog's per-file min/max in `add.stats` comes from Parquet statistics or is computed by lakelog at write time for numeric and timestamp columns. For string columns, treat min as a lower bound and max as an upper bound only: skip files when max < value or min > value, never assume a bound exists in the data, and treat missing stats as "cannot skip". Test with a string longer than any truncation limit.
