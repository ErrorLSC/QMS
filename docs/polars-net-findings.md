# Polars.NET findings

What using Polars.NET for QMS has turned up, newest last.

| # | Found | Status |
|---|---|---|
| 1 | `ReadDatabase` read a `BigInteger` column (DuckDB's HUGEINT, the type of its integer sums) as a struct of BigInteger's properties: the value was lost without an error. `WriteToAdbc` failed on `Int128` columns. | Fixed in Polars.NET `e9eff0ae` |
| 2 | `ReadDatabase` made every decimal column `decimal[38,18]`, whatever the database declared; values of more than 20 integer digits failed. | Fixed in Polars.NET `1840f345` |
| 3 | `ReadDatabase` over Microsoft.Data.Sqlite: a column's type is that of its first row, and later values are converted to it without an error. | Fixed in Polars.NET `c9051286` |
| 4 | `ReadDatabase` over System.Data.SQLite: an `INT` column is read as 32 bits, so `3000000000` became -1294967296. Found while comparing the two providers; QMS does not use this one. | Fixed in Polars.NET `d24b0065` |

## 3. SQLite columns of mixed values

SQLite types values, not columns. Its provider's `GetFieldType` looks at the first row, and `GetInt64` converts whatever
comes later:

| Column holds | First row | Read as |
|---|---|---|
| `3`, `2.75` | `3` | `i64`: 3, **2** |
| `2.75`, `3` | `2.75` | `f64`: 2.75, 3.0 |
| `3`, `'abc'` | `3` | `i64`: 3, **0** |
| an expression: null, `1.5` | null | `binary` |

The conversion was the provider's, but the loss was silent in Polars.NET. Since the fix, the first 10 000 rows decide a
column's type together (integers with reals are `f64`, numbers with text `str`), and a later value that does not fit it
exactly fails the read. SQLite's ADBC driver always did this.

`SqliteImport` keeps its own guards: it fixes the type of each column in advance and checks `typeof` before reading,
where Polars.NET would choose a type that fits the data.
