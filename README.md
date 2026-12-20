# QMS

QMS is a supply planning system for a spare parts business. From order history, stock, open purchase orders and deliveries, it works out what each item's demand looks like, forecasts it, sets safety stock, measures lead times, predicts when open orders will arrive, and decides what to order next, from which vendor and by which transport mode.

![The warehouse week by week: its bins in three dimensions, what came in and went out, and what the plan brings](docs/images/warehouse.png)

*The warehouse week by week: what came in and went out, and how the bins fill and empty as the plan goes.*

![The loading page: a vendor's sailings, how full each is and what it costs, and the instruction to the vendor](docs/images/loading.png)

*The sailings: how full each is and what it costs, and the loading instruction to the vendor.*

Both show the invented business of the [test environment](#a-test-environment), which one command makes.

## The origin and showcase of Polars.NET

[Polars.NET](https://github.com/ErrorLSC/Polars.NET) grew out of QMS, and QMS is where it is tried on real work. QMS began as a Python and pandas project; it has been rewritten in C# on .NET 11 with Polars.NET.

Every query in QMS is written in LINQ over plain C# records, and every one of them is executed by the native Polars engine: none falls back to running .NET code row by row. The tests check this by asserting that a query's plan reads `100% Native Pushdown`. The only C# loops are the week-by-week simulations and MRP's projection of the coming weeks, whose state carries from one week to the next; they prepare their data with LINQ. Container lot sizing is a model for OR-Tools' CP-SAT solver.

## What it does

- **Demand classification.** Each item at each warehouse by the shape of its weekly demand (steady, intermittent, burst, trended, seasonal, …) and how active it is; a replaced item's demand counts for its replacement.
- **Forecast.** A method per demand type: weighted mean, Croston's method, a trend line, a seasonal profile; TSB as an option.
- **Safety stock.** By demand type and a service level set by the variability of demand, the lead time and the item's cost.
- **Lead times and ETAs.** Transport and prepare times measured from the deliveries, the mode a shipment really came by, freight per route; when each open purchase order line will arrive.
- **SmartMRP.** What to order now, from which vendor, by sea or by air: planned by the sea's lead time, flying only what would fall short before the sea arrives.
- **The planners' own forecasts and new products.** In a scenario, for an item, month by month: the same each month, like another item times a ratio, a total spread over the months, or by any of the statistical methods, each shown with how it did on the item's past; worked out, looked at, changed, and taken in place of the statistical one until its last month. A product nobody has ordered yet is planned from such a forecast, with a safety stock by the weeks of the item it is like, until its own orders tell enough.
- **Forecast score.** Once a month of a planner's forecast is over: was it nearer to what came than the item's history, both as they stood when it was published? By reason and by where the numbers came from; a new product, which has no history, apart.
- **Pegging, netting and return to forecast.** Which supply meets which demand; the demand told apart by what the plan before committed, and served by that priority where supply is short; what supply commits to each forecast week.
- **Supply network.** Warehouses that supply others (lanes in SUPPLY_LANE) are planned level by level: what a branch needs week by week is demand of the warehouse that sends it, beside its own customers', and leaves by parcel or by truck (2, 4 and 10 t, or whatever the settings name). Goods too long for parcels need a truck whose bed takes them; other goods ride along for nothing, and may leave up to two weeks early for it (CP-SAT). Orders of internal customers (CUSTOMER_MASTER) are no demand to forecast. The safety stock that covers the branch's customers is held once: item by item, either the warehouse that sends holds what the branch does not, and never less than its own customers need, or the branch covers the whole chain.
- **Container consolidation.** The heavy goods that go by sea, shipped by 20GP box or LCL, each week's lot sized by CP-SAT (OR-Tools) to the least freight and holding. The purchase order lines the vendor has not shipped yet are in the box first: when each is best loaded, and which are long overdue.
- **Backtest and simulations.** The chain run again at past cuts against the demand that followed, to compare forecast methods (an ML.NET model among them, fed through `Polars.NET.ML`) and safety-stock policies; shipping and consolidation policies played again week by week.
- **Inventory plan.** The ETAs coming in and the forecast going out over the planning horizon (26 weeks by default), kept by partial week (a week, beginning on any day, cut where a calendar month ends) so that weeks and months both add up from it. The statistics stay weekly; a week is shared by the buckets its days fall in, and a week or month the plan holds only part of (begun before the as-of, or cut by the horizon) is marked incomplete.
- **Demand alerts.** The items ordered far more, or far less, in the last four weeks than in any four of the year before: who ordered, whether the stock lasts until a new order comes, what is still on order for nothing. And whether the history can be trusted: order lines that fall away altogether, or weeks that hold fewer than the plan published last counted, are lost data before they are lost customers. So are orders that jump from line 1 to line 4. A plan made of such a history is held: no command publishes it until someone entitled to has approved it, for those data alone (`qms release`, the Plan release page).
- **Plans and decisions.** Every run's tables are kept by day in an Iceberg lake, drafted, compared and published. The orders proposed are one list: SmartMRP's, with the consolidation's in place of those by sea it replaces, saying what comes early to fill a box. Planners approve, change or reject them once published, each change with a reason, in an append-only SQLite log. `qms order export` writes what they approved for the buyers (Excel, CSV or JSON), each line once, then only what changed or was cancelled.

## Running it

Requirements: the .NET 11 SDK. QMS builds against Polars.NET 1.2.0; until that version is published, its packages come from a local feed (see `nuget.config`).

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

The planners' pages (`src/QMS.Web`, Blazor on the server) read the lake with the same LINQ and record decisions in the planners' file: the orders proposed, why, what each item's supply meets, approved, changed or rejected one by one or together. Goods that as a rule never fly (too long for air) have a page of their own: what would fly were it allowed, who waits, the e-mail that asks for an exception, and whose approval, within their limit, ordered it (`qms approver` keeps who may approve what). An order line with more than a million yen (`qms approver threshold`) of replenishment, the pieces beyond those customers wait for, is asked for from its approve button, and reaches the buyers once approved. Several can be asked for in one e-mail and answered at once, the limit being on what they come to together. Goods that pass through the books but never through the warehouse are left out of planning with `qms item deactivate`. The sailings have a page too: how full each is and what it costs, what moving a line to another week would change, and the loading instruction to the vendor. It follows what is decided on the orders, plans the sailings again on request, and keeps a loading settled with the vendor, which every later run plans around. The network has a page: who sends what to whom, and what leaves for the branches each week. Sales have the return to forecast: what can be promised week by week, what cannot, and why. The warehouse is drawn bin by bin in three dimensions, each as big as its place among the others says (`qms bin size` puts right what was measured): where the stock lies and of which business line, what is picked most, and which items are ordered together (Louvain communities) yet stored apart. It says what to move: light goods down to where no forklift is needed, heavy ones up to make room, and what is picked often nearer, by the year's orders walked again; and where goods without a bin may go, by where goods alike lie (`qms bin mark` says which of the ERP's codes are no bins). `dotnet run --project src/QMS.Web` opens them on http://localhost:5080. There is no sign-in yet: decisions are recorded as the user the server runs as, so keep it on this machine.

The HTTP API (`src/QMS.Api`), for other systems, serves the lake's plans as Arrow IPC streams (`GET /api/plans/{table}`), the planners' worklist (`GET /api/worklist?day=`) and their decisions (`GET`/`POST /api/decisions`). Its settings `Qms:Lake` and `Qms:Overrides` name the lake and the decisions' SQLite file.

### A test environment

No data of your own? `qms mock` makes an invented business: two years of it (2025-01-01 to 2026-12-31), imported into a lake of its own and planned, in under a minute.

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

## License

MIT. See [LICENSE](LICENSE).
