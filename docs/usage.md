# Running QMS

Back to the [README](../README.md).

Requirements: the .NET 11 SDK. [Polars.NET](https://www.nuget.org/packages/Polars.NET) 1.2.0 and everything else come from nuget.org. The native engines referenced are those for Windows x64, Linux x64 and macOS on Apple silicon; for Linux on ARM or musl (Alpine), add its package (`Polars.NET.Native.linux-arm64`, `Polars.NET.Native.linux-musl-x64`, `Polars.NET.Native.linux-musl-arm64`) to `src/QMS.Core/QMS.Core.csproj`. On Apple silicon the learnt forecast that `backtest` and `explain` measure may not run, as ML.NET ships no native FastTree library for it; the plan and the pages do not use it.

```
dotnet build
dotnet test
```

The warehouse's data come from a SQLite database, which is only read. `qms lake import` copies its tables into the lake (Iceberg tables under `[lake] path`), comparing every cell. The chain then reads and writes the lake: there is no other database. Each step takes an as-of date (yyyy-MM-dd); `run` does them all in order. A run's tables go to the lake's draft when `[lake] review` is on, and `qms lake publish` makes them the plan of record (a lake an earlier version wrote is brought up to date with `qms lake migrate`):

```
qms lake import <WHMaster.db>
qms run <as-of> [--from <step>] [--config <qms.toml>]
qms lake diff <as-of>
qms lake publish <as-of>
```

The steps are `classify`, `forecast`, `safety`, `leadtime`, `eta`, `mrp`, `consolidate`, `inventory` and `alerts`; `backtest`, `explain`, `simulate` and `fcl` measure and print without writing. `qms --help` lists the commands, `qms <command> --help` explains one (System.CommandLine, drawn with Spectre.Console). Run them with `dotnet run --project src/QMS.Cli -- <command> ...`.

Settings live in `qms.toml` in the working directory (or the file given with `--config`): copy `qms.sample.toml`, which explains every key. The real file is kept out of git, as it names vendors. A command's option wins over the file, the file over the code's defaults; an unknown key is an error.

`dotnet run --project src/QMS.Web` opens the [planners' pages](features.md#the-planners-pages) on http://localhost:5080. There is no sign-in yet: decisions are recorded as the user the server runs as, so keep it on this machine.

The HTTP API (`src/QMS.Api`), for other systems, serves the lake's plans as Arrow IPC streams (`GET /api/plans/{table}`), the planners' worklist (`GET /api/worklist?day=`) and their decisions (`GET`/`POST /api/decisions`). Its settings `Qms:Lake` and `Qms:Overrides` name the lake and the decisions' SQLite file.

## A test environment

No data of your own? `qms mock` makes an invented business: two years of it (2025-01-01 to 2026-12-31), imported into a lake of its own and planned, in about a minute.

```
dotnet run --project src/QMS.Cli -- mock data/mock
dotnet run --project src/QMS.Web --launch-profile test
```

The pages then open on http://localhost:5081, marked as test data, with their own lake and planners' file; every command takes the environment with `--config data/mock/qms.toml`. Items, names, vendors, customers and orders are made up from a seed (`--seed`, `--scale`, `--as-of`), and the generator (`src/QMS.Mock`) reads no real data. Only the bins' places are real: the coordinates of a warehouse since sold, without its codes; a small regional branch beside it, to switch to on the warehouse page, is made up whole, and is supplied from the main warehouse. It has everything the pages and steps look for (each demand type and plan exception, goods that never fly, boxes to fill, replaced items, kits, returns), and what the ERP would not give: STOCK_LEDGER, every movement of the stock.

The business data QMS was built on are not part of this repository. Tests that need them look for `data/WHMaster.db` and are skipped without it; the others run on data they make themselves. Where a C# result differs from what the Python version stored, the tests name and count the differences.

## Layout

| Path | What is there |
|---|---|
| `src/QMS.Core/Demand` | weekly demand, classification, forecast, safety stock, MRP, SmartMRP, backtest |
| `src/QMS.Core/LeadTime` | transport and prepare times, transport modes, preferences, delivery behaviour, freight |
| `src/QMS.Core/Eta` | ETAs of open purchase order lines |
| `src/QMS.Core/Planning` | the plan calendar (buckets, business days), the inventory plan |
| `src/QMS.Core/Network` | the lanes between the warehouses, the transfers planned by them |
| `src/QMS.Core/Route` | candidate routes of an item, shipping simulation |
| `src/QMS.Core/Fcl` | weight and volume of goods, container lot sizing (CP-SAT), consolidation, its simulation |
| `src/QMS.Core/Changes`, `Storage` | comparing tables, the lake (Iceberg) and the chain's store on it, reading the SQLite warehouse |
| `src/QMS.Core/Decisions` | planners' decisions on published plan lines (SQLite, append-only), the worklist |
| `src/QMS.Core/Scenarios`, `Runs` | what-if scenarios and what they leave in production; the chain, its settings, a scenario's run and publication |
| `src/QMS.Cli` | the `qms` command |
| `src/QMS.Mock` | the invented business of the test environment |
| `src/QMS.Api` | HTTP API: plans from the lake as Arrow streams, the worklist, decisions |
| `src/QMS.Web` | the planners' pages (Blazor): what they enter and try out, orders to decide on |
| `tests/QMS.Tests` | unit tests, and tests against the stored results of the Python version |
| `archive/python` | the original Python version, kept for reference |
