# Polars.NET findings

What using Polars.NET for QMS has turned up, newest last.

| # | Found | Status |
|---|---|---|
| 1 | `ReadDatabase` read a `BigInteger` column (DuckDB's HUGEINT, the type of its integer sums) as a struct of BigInteger's properties: the value was lost without an error. `WriteToAdbc` failed on `Int128` columns. | Fixed in Polars.NET `e9eff0ae` |
| 2 | `ReadDatabase` made every decimal column `decimal[38,18]`, whatever the database declared; values of more than 20 integer digits failed. | Fixed in Polars.NET `1840f345` |
| 3 | `ReadDatabase` over Microsoft.Data.Sqlite: a column's type is that of its first row, and later values are converted to it without an error. | Fixed in Polars.NET `c9051286` |
| 4 | `ReadDatabase` over System.Data.SQLite: an `INT` column is read as 32 bits, so `3000000000` became -1294967296. Found while comparing the two providers; QMS does not use this one. | Fixed in Polars.NET `d24b0065` |
| 5 | LINQ: a step after `new DateOnly(x.Date.Year, 1, 1)` kept the whole query out of the engine, and the error named no culprit. Found while numbering weeks. Dates and times built from columns, `DayNumber`, and `AddDays` to `AddYears` of a column now run in the engine. | Fixed in Polars.NET `4f924400`, `99d8850f`, `d9ffad11`, `c9e0a1f9` |
| 6 | LINQ: `DistinctBy` with a key that computes something compared columns named like the key's members, without an error. | Fixed in Polars.NET `4f924400` |
| 7 | LINQ: a query whose result is a value built by a constructor gave its first argument: `new DateTime(date, time)` lost the time. Comparing a `DateTimeOffset` column with a constant failed. | Fixed in Polars.NET `11988c1b` |
| 8 | LINQ: a `let` holding a subquery, after a left join, answered from the data of an earlier run of the same query, without an error. Found by the rule tests of the demand classification, which run one query over several sets of data. | Fixed in Polars.NET `f0f7be35` |
| 9 | LINQ: `Quantile(q, method)` over a window ignored the method and took `Nearest`. Found because the classification did not match the stored one. | Fixed in Polars.NET `f0f7be35` |
| 10 | LINQ: `let key = new { x.A, x.B }` kept the query out of the engine. Found while naming the key of the windows in the trend of demand. | Fixed in Polars.NET `b8f54674` |
| 11 | LINQ: names that occur twice in a query (parameters, members, columns) could give another column's values, without an error. Found while testing 10, then measured with random queries. | Fixed in Polars.NET `b8f54674`, `6abf6626` |
| 12 | LINQ: `JoinAsOf` with group selectors takes the inner sequence in the order it comes: unsorted by the key, it matches the wrong row without an error, and Polars prints a warning on every call that it cannot check the order (the LINQ overloads have no `checkSorted`). Found while giving the backtest the lead times as they were at each cut. | Fixed in Polars.NET `0397b338`: both sides are sorted by their key |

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

`WarehouseSource` (which `qms lake import` reads through) keeps its own guards: it fixes the type of each column in advance and checks `typeof` before reading,
where Polars.NET would choose a type that fits the data.
