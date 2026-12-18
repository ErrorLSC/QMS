# QMS

QMS is a supply planning system for a spare parts business. From order history, stock, open purchase orders and deliveries, it works out what each item's demand looks like, forecasts it, sets safety stock, measures lead times, predicts when open orders will arrive, and decides what to order next, from which vendor and by which transport mode.

## The origin and showcase of Polars.NET

[Polars.NET](https://github.com/ErrorLSC/Polars.NET) grew out of QMS, and QMS is where it is tried on real work. QMS began as a Python and pandas project; it has been rewritten in C# on .NET 11 with Polars.NET.

Every query in QMS is written in LINQ over plain C# records, and every one of them is executed by the native Polars engine: none falls back to running .NET code row by row. The tests check this by asserting that a query's plan reads `100% Native Pushdown`. The only C# loops are the week-by-week simulations and MRP's projection of the coming weeks, whose state carries from one week to the next; they prepare their data with LINQ. Container lot sizing is a model for OR-Tools' CP-SAT solver.

What using Polars.NET here has turned up is listed in [docs/polars-net-findings.md](docs/polars-net-findings.md).

## What it does

- **Demand classification.** Each item at each warehouse is classified by its weekly demand (steady, intermittent, burst, trended, seasonal, single, new, replaced) and by how active it is. Demand of a replaced item counts for its replacement. Kits received from assembly jobs are not counted as demand; returns are.
- **Forecast.** A method per demand type: a weighted quantile, Croston's method, a trend line, a seasonal profile, a weighted mean. TSB is available as well.
- **Safety stock.** By demand type and a service level that rises with the variability of demand and the lead time, and falls with the item's cost.
- **Lead times.** From the deliveries: transport times by vendor, warehouse and mode; prepare times by item; the modes items really came by (a shipment booked by sea but delivered in days went by air); delivery behaviour and batch profiles; freight charges fitted per route.
- **ETA.** When each open purchase order line is expected: the vendor's confirmed date, the invoice date plus the transport time, or a simulation of the batches still to come.
- **SmartMRP.** What to order now. Each item is planned by its sea route's lead time; what would fall short of the safety stock before the sea shipment arrives is flown, as part of the order, and the rest goes by sea; goods too long for air never fly. Every line names the vendor, the mode, the quantity, the expected arrival and the freight.
- **Container consolidation.** For the heavy goods of the business lines named in the settings, which go by sea: the lines SmartMRP orders now and those it would order in the coming weeks are shipped by 20GP box or LCL, each week's lot sized by CP-SAT (OR-Tools) to the least freight, customs and holding, so that lines due later come now where they fill a box. Lines due the same week differ only in what they cost to hold, so the model sizes kilograms by due week and deals them back to lines; an exact dynamic programme checks it. Weight and volume come from the net weight, packing and a density by kind of goods. Which business lines are consolidated and which goods may never fly are the business's and live in the settings (`[cargo]`), not in the code.
- **Virtual stock transactions.** The ETAs coming in and the forecast going out, week by week.
- **Backtest.** At a cut every four weeks, the chain runs on the data up to the cut, and its forecast and safety stock are set against the demand that followed. Forecast methods can be compared on every item, among them a learnt one: an ML.NET gradient-boosted tree model (FastTree, Tweedie loss) for all items at once, trained at each cut on the items' history at earlier weeks and fed from Polars through `Polars.NET.ML`'s `IDataView`. It is not part of the stored forecast. `qms explain` shows what its features do: the model trained at a cut, each feature shuffled on the weeks after it (permutation importance), next to the trees' own gain. `qms backtest ... --safety` sets safety stock policies against each other on the items that have one: the formula, the formula scaled by a factor fitted on the early cuts and judged on the late ones, and a stock learnt by a quantile regression forest (ML.NET's FastForest, its trees walked for the quantiles); covered against aimed, and forecast plus stock against demand.
- **Shipping simulation.** The weeks played again with three policies (always the quickest route, always by sea, sea first with air when needed), against the demand that came. `qms fcl` plays them again for the consolidated lines: shipped as today (two shipments a week), a week pooled, or consolidated into boxes; at box prices to try, at a fill to reach, or with the safety stock fitted on the early weeks and judged on the late.

## Running it

Requirements: the .NET 11 SDK. QMS builds against Polars.NET 1.2.0; until that version is published, its packages come from a local feed (see `nuget.config`).

```
dotnet build
dotnet test
```

The data live in a DuckDB database, imported from a SQLite source. Each step of the chain takes the database and an as-of date (yyyy-MM-dd), and the steps run in this order; `run` does them all:

```
qms import    <source.db> <qms.duckdb> [--replace]
qms classify  <qms.duckdb> <as-of>
qms forecast  <qms.duckdb> <as-of>
qms safety    <qms.duckdb> <as-of>
qms leadtime  <qms.duckdb> <as-of>
qms eta       <qms.duckdb> <as-of>
qms mrp       <qms.duckdb> <as-of>
qms consolidate <qms.duckdb> <as-of> [--hub <vendor>] [--box-price <yen>] [--config <qms.toml>]
qms virtual   <qms.duckdb> <as-of>
qms run       <qms.duckdb> <as-of> [--from <step>] [--config <qms.toml>]
qms backtest  <qms.duckdb> <first cut, a Sunday> <last day of the data> [--compare methods|ml|safety]
qms explain   <qms.duckdb> <cut, a Sunday> <last day of the data>
qms simulate  <qms.duckdb> <first cut, a Sunday> <last day of the data> [--scale-safety]
qms fcl       <qms.duckdb> <first cut, a Sunday> <last day of the data> [--hub <vendor>] [--box-factors <x>...] [--target-fill <share>] [--fit-safety]
```

Run them with `dotnet run --project src/QMS.Cli -- <command> ...`; `qms --help` lists them, `qms <command> --help` explains one. The command line is parsed by System.CommandLine (typed arguments; a cut that is not a Sunday is refused with the Sunday before it offered) and drawn with Spectre.Console. Tab completion works through `dotnet-suggest` (`dotnet tool install -g dotnet-suggest`, then its shell script). The backtest, the explanation and the simulation only print; the other commands write their tables.

Settings live in `qms.toml` in the working directory (or the file given with `--config`): copy `qms.sample.toml`, which names every key. The real file is kept out of git, as it names vendors. A command's option wins over the file, the file over the code's defaults; an unknown key is an error. Sections so far: `[consolidation]` (with it, `run` consolidates after `mrp`), `[holding]`, `[cargo]` and `[safety]` (the safety stock's scale, service levels and the formula of each demand type; read by `safety`, `simulate` and `fcl`) and `[forecast]` (the method each demand type is forecast by; read by every step that forecasts: `forecast`, `safety`, `mrp`, `virtual`, `consolidate`, and the simulations) and `[mrp]` (MOQ and lot rounding; read by `mrp`, `consolidate` and `fcl`). The backtest compares settings of its own.

The business data QMS was built on are not part of this repository. Tests that need them look for `data/WHMaster.db` and are skipped without it; the others run on data they make themselves. Where a C# result differs from what the Python version stored, the tests name and count the differences.

## Layout

| Path | What is there |
|---|---|
| `src/QMS.Core/Demand` | weekly demand, classification, forecast, safety stock, MRP, SmartMRP, backtest |
| `src/QMS.Core/LeadTime` | transport and prepare times, transport modes, preferences, delivery behaviour, freight |
| `src/QMS.Core/Eta` | ETAs of open purchase order lines, virtual stock transactions |
| `src/QMS.Core/Route` | candidate routes of an item, shipping simulation |
| `src/QMS.Core/Fcl` | weight and volume of goods, container lot sizing (CP-SAT), consolidation, its simulation |
| `src/QMS.Core/Changes`, `Storage` | comparing and writing tables, DuckDB access, SQLite import |
| `src/QMS.Core/Decisions` | planners' decisions on published plan lines (SQLite, append-only), the worklist |
| `src/QMS.Cli` | the `qms` command |
| `src/QMS.Api` | HTTP API: plans from the lake as Arrow streams, the worklist, decisions |
| `tests/QMS.Tests` | unit tests, and tests against the stored results of the Python version |
| `archive/python` | the original Python version, kept for reference |

## License

MIT. See [LICENSE](LICENSE).
