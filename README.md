# QMS

QMS is a supply planning system for a spare parts business. From order history, stock, open purchase orders and deliveries, it works out what each item's demand looks like, forecasts it, sets safety stock, measures lead times, predicts when open orders will arrive, and decides what to order next, from which vendor and by which transport mode.

## The origin and showcase of Polars.NET

[Polars.NET](https://github.com/ErrorLSC/Polars.NET) grew out of QMS, and QMS is where it is tried on real work. QMS began as a Python and pandas project; it has been rewritten in C# on .NET 11 with Polars.NET.

Every query in QMS is written in LINQ over plain C# records, and every one of them is executed by the native Polars engine: none falls back to running .NET code row by row. The tests check this by asserting that a query's plan reads `100% Native Pushdown`. The only C# loops are the week-by-week simulations and MRP's projection of the coming weeks, whose state carries from one week to the next; they prepare their data with LINQ. Container lot sizing is a model for OR-Tools' CP-SAT solver.

What using Polars.NET here has turned up is listed in [docs/polars-net-findings.md](docs/polars-net-findings.md).

## What it does

- **Demand classification.** Each item at each warehouse by the shape of its weekly demand (steady, intermittent, burst, trended, seasonal, …) and how active it is; a replaced item's demand counts for its replacement.
- **Forecast.** A method per demand type: weighted mean, Croston's method, a trend line, a seasonal profile; TSB as an option.
- **Safety stock.** By demand type and a service level set by the variability of demand, the lead time and the item's cost.
- **Lead times and ETAs.** Transport and prepare times measured from the deliveries, the mode a shipment really came by, freight per route; when each open purchase order line will arrive.
- **SmartMRP.** What to order now, from which vendor, by sea or by air: planned by the sea's lead time, flying only what would fall short before the sea arrives.
- **Container consolidation.** The heavy goods that go by sea, shipped by 20GP box or LCL, each week's lot sized by CP-SAT (OR-Tools) to the least freight and holding.
- **Backtest and simulations.** The chain run again at past cuts against the demand that followed, to compare forecast methods (an ML.NET model among them, fed through `Polars.NET.ML`) and safety-stock policies; shipping and consolidation policies played again week by week.
- **Plans and decisions.** Every run's tables are kept by day in an Iceberg lake, drafted, compared and published. Planners approve, change or reject published order lines, each change with a reason, in an append-only SQLite log.

## Running it

Requirements: the .NET 11 SDK. QMS builds against Polars.NET 1.2.0; until that version is published, its packages come from a local feed (see `nuget.config`).

```
dotnet build
dotnet test
```

The warehouse's data come from a SQLite database, which is only read. `qms lake import` copies its tables into the lake (Iceberg tables under `[lake] path`), comparing every cell. The chain then reads and writes the lake. Each step takes an as-of date (yyyy-MM-dd); `run` does them all in order. A run's tables go to the lake's draft when `[lake] review` is on, and `qms lake publish` makes them the plan of record:

```
qms lake import <WHMaster.db>
qms run       <database> <as-of> [--from <step>] [--config <qms.toml>]
qms lake diff <as-of>
qms lake publish <as-of>
```

The steps are `classify`, `forecast`, `safety`, `leadtime`, `eta`, `mrp`, `consolidate` and `virtual`; `backtest`, `explain`, `simulate` and `fcl` measure and print without writing. The `<database>` argument is left over from DuckDB, which is being retired: with `[lake] raw` it is not opened, though it must still name an existing file. `qms --help` lists the commands, `qms <command> --help` explains one (System.CommandLine, drawn with Spectre.Console). Run them with `dotnet run --project src/QMS.Cli -- <command> ...`.

Settings live in `qms.toml` in the working directory (or the file given with `--config`): copy `qms.sample.toml`, which explains every key. The real file is kept out of git, as it names vendors. A command's option wins over the file, the file over the code's defaults; an unknown key is an error.

The HTTP API (`src/QMS.Api`) serves the lake's plans as Arrow IPC streams (`GET /api/plans/{table}`), the planners' worklist (`GET /api/worklist?day=`) and their decisions (`GET`/`POST /api/decisions`). Its settings `Qms:Lake` and `Qms:Overrides` name the lake and the decisions' SQLite file.

The business data QMS was built on are not part of this repository. Tests that need them look for `data/WHMaster.db` and are skipped without it; the others run on data they make themselves. Where a C# result differs from what the Python version stored, the tests name and count the differences.

## Layout

| Path | What is there |
|---|---|
| `src/QMS.Core/Demand` | weekly demand, classification, forecast, safety stock, MRP, SmartMRP, backtest |
| `src/QMS.Core/LeadTime` | transport and prepare times, transport modes, preferences, delivery behaviour, freight |
| `src/QMS.Core/Eta` | ETAs of open purchase order lines, virtual stock transactions |
| `src/QMS.Core/Route` | candidate routes of an item, shipping simulation |
| `src/QMS.Core/Fcl` | weight and volume of goods, container lot sizing (CP-SAT), consolidation, its simulation |
| `src/QMS.Core/Changes`, `Storage` | comparing tables, the plan lake (Iceberg), reading the SQLite warehouse, the DuckDB store being retired |
| `src/QMS.Core/Decisions` | planners' decisions on published plan lines (SQLite, append-only), the worklist |
| `src/QMS.Cli` | the `qms` command |
| `src/QMS.Api` | HTTP API: plans from the lake as Arrow streams, the worklist, decisions |
| `tests/QMS.Tests` | unit tests, and tests against the stored results of the Python version |
| `archive/python` | the original Python version, kept for reference |

## License

MIT. See [LICENSE](LICENSE).
