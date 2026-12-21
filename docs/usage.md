# Running QMS

Back to the [README](../README.md).

Requirements: the .NET 11 SDK. [Polars.NET](https://www.nuget.org/packages/Polars.NET) 1.2.0 and everything else come from nuget.org. The native engines referenced are those for Windows x64, Linux x64 and macOS on Apple silicon; for Linux on ARM or musl (Alpine), add its package (`Polars.NET.Native.linux-arm64`, `Polars.NET.Native.linux-musl-x64`, `Polars.NET.Native.linux-musl-arm64`) to `src/QMS.Core/QMS.Core.csproj`. On Apple silicon the learnt forecast that `backtest` and `explain` measure may not run, as ML.NET ships no native FastTree library for it; the plan and the pages do not use it.

```
dotnet build
scripts/regress.sh        # the tests that fit what changed since origin/main; `full` for all, --help for the groups
```

The warehouse's data come from a SQLite database, which is only read. `qms lake import` copies its tables into the lake (Iceberg tables under `[lake] path`), comparing every cell. The chain then reads and writes the lake: there is no other database. Each step takes an as-of date (yyyy-MM-dd); `run` does them all in order. A run's tables go to the lake's draft when `[lake] review` is on, and `qms lake publish` makes them the plan of record (a lake an earlier version wrote is brought up to date with `qms lake migrate`):

```
qms lake import [<WHMaster.db>]
qms run <as-of> [--from <step>] [--config <qms.toml>]
qms lake diff <as-of>
qms lake publish <as-of>
```

Without a file named, `lake import` takes the settings' `[warehouse] path`. The same is done from the [Data summary page](features.md#the-planners-pages) and by the API, which import that file and no other, and leave every plan in the draft until someone publishes it.

Whatever writes the lake takes turns, be it a command, the pages or the API: one job at a time, the others refused until it is over. A backtest begun from the pages or the API takes its turn too, although it writes nothing there: a planning run beside it would have less of the machine. The turn is a lock on a file in the lake (`.writing`), which the system gives back when its process ends, so a process killed blocks nobody. The jobs are kept in the planners' file. One that was interrupted is shown so: an import is then to be repeated before the pages or the API run a plan, the draft of a run is not published, and a publication is completed by publishing again.

The steps are `classify`, `forecast`, `safety`, `leadtime`, `eta`, `mrp`, `consolidate`, `inventory` and `alerts`; `backtest`, `explain`, `simulate` and `fcl` measure and print without writing. `backtest` measures the forecast and the safety stock by the settings file, as the plan is made; `--compare methods`, `ml` and `trended` are there alone, the rest is on the Backtest page too. `qms --help` lists the commands, `qms <command> --help` explains one (System.CommandLine, drawn with Spectre.Console). Run them with `dotnet run --project src/QMS.Cli -- <command> ...`.

Settings live in `qms.toml` in the working directory (or the file given with `--config`): copy `qms.sample.toml`, which explains every key. The real file is kept out of git, as it names vendors. A command's option wins over the file, the file over the code's defaults; an unknown key is an error.

`dotnet run --project src/QMS.Web` opens the [planners' pages](features.md#the-planners-pages) on http://localhost:5080. They ask who you are: see [accounts](#accounts).

The HTTP API (`src/QMS.Api`), for other systems, serves the lake's plans as Arrow IPC streams (`GET /api/plans/{table}`), the planners' worklist (`GET /api/worklist?day=`) their decisions (`GET`/`POST /api/decisions`), who may approve what (`/api/approvers`), the lists of reasons (`/api/reasons`), the items left out (`/api/inactive-items`), the words of the exceptions' causes (`/api/causes`), the standing route priorities (`/api/route-priorities`), the bins (`/api/bins/codes`, `/api/bins/sizes`) and the changes asked of the ERP (`/api/requests`). `GET /api/orders` is what the buyers are to be told; `POST /api/orders/exports` records it as told, once, and `GET /api/orders/exports/{id}?format=xlsx` hands that export out as often as needed. It also does the heavy work: `POST /api/imports`, `POST /api/runs` (`{"asOf": "yyyy-MM-dd"}`) and `POST /api/scenarios/{id}/run` answer 202 with a job, followed at `GET /api/jobs/{id}` until it has an `endedAt`; what cannot be done now is a 409 that says why. `GET /api/data-summary` is what was imported, reconciled; `PUT /api/data-summary/limits` (`historyLoss` and `otherLoss` in per cent, `staleDays`) sets from where it marks a loss or old data. `GET /api/items?search=` finds items, and `GET /api/item?number=&warehouse=` is what the published plan knew of one and how its order was come by. `GET /api/parameters` is what the published plan was calculated with, beside the settings' values now, and `GET /api/parameters/loading` what containers and trucks are loaded by. `GET /api/freight` is the freight tariffs: each lane, a leg from one node (`{"kind": "Vendor", "code": "V1"}`; kinds `Vendor`, `Warehouse`, `Port`, `Centre`; code `*` for any) to another by a mode, charged by quantity (`POST /api/freight/rates`: `base`, `perTon`) or by units chartered whole (`POST /api/freight/units`: `unit`, `price`, `kg`, `litres`, `lengthM`), each valid from `validFrom` to `validTo` (left out: without limit; the periods of one tariff do not overlap) and with what planning takes it for; `.../remove` takes one out by its lane and `validFrom`. A lane's transit days (`POST /api/freight/transits`: `mode`, `from`, `to`, `days`; `.../transits/remove`) come before the transport days measured from the deliveries: a vendor's route to a warehouse takes its lane's, else those to the shared port and on from it. Charges at a node (`POST /api/freight/charges`: `mode`, `node`, `kind` (`DomesticFreight`, `Customs`, `Devanning`, `Handling`, `Other`), `basis` (`Shipment`, `ChargeableKg` with `kgPerM3`, `GoodsValue` in per cent, `Miscellaneous`), `amount`) are the charges a shipment meets there, such as customs clearance and the delivery on from the port; a sailing is planned with the Vessel amounts a shipment at the port, else 35,000 yen, marked as assumed; `.../charges/remove` takes one out by its mode, node, kind, basis and `validFrom`. A vendor is named by its vendor code, which the vendor master of the latest import must know. `POST /api/freight/import` takes a CSV file another system made as its body and sets all its rows or none, marked imported. A run takes the tariffs valid on its day and keeps them with the plan (FREIGHT_TARIFFS); `GET /api/freight/lanes?day=` is what each lane of a published plan was charged by: a tariff, or, where it had none, an estimate from the freight invoices (marked as such). Prices are not settings: the settings file has no container prices, trucks or charges at the port. `GET /api/shipments` is the shipments that went, the planners' file's and the ERP's freight invoices of numbers it has not, each with its freight and charges in yen and what is missing; `GET /api/shipments/{no}` is one with its invoices, PO lines, charges, packing list and documents. `POST /api/shipments/import[?edi=true]` takes a CSV file of invoice lines as its body (`ShipmentNo`, `InvoiceNo`, `InvoiceDate`, `Currency`, `Mode`, `FromType`, `From`, `ToType`, `To`, and `Port`, `Shipped`, `Arrived`, `Delivered`, `NetKg`, `GrossKg`, `Litres`, `ChargeableKg`, `Freight`, `GoodsValue`, `PONUM`, `POLINE`, `ITEMNUM`, `Quantity`), a shipment sent again taking the place of its number's; `POST /api/shipments/packages/import` packing lists (`ShipmentNo`, `PackageNo`, `LengthCm`, `WidthCm`, `HeightCm`, `NetKg`, `GrossKg`); `POST /api/shipments/containers/import` the containers of bills of lading (`ShipmentNo`, `ContainerNo`, `Type`, `SealNo`); `POST /api/shipments` enters one by hand; `POST /api/shipments/{no}/charges` (`kind`: `DomesticFreight`, `Customs`, `Devanning`, `Handling`, `Duty`, `Other`; `currency`, `amount`, `note`) and `POST /api/shipments/{no}/documents` (`kind`: `Invoice`, `BillOfLading`, `AirWaybill`, `PackingList`, `CustomsDeclaration`, `Other`; `link`, `reference`) add to a shipment, `.../charges/remove` and `.../documents/remove` take out by `id`. `GET /api/shipments/loadings` is the loadings settled with the vendors against the sea shipments that took their lines (`sailings`, `lines`, `unplanned`). `GET /api/shipments/calibration` is the tariffs against the shipments of the year to the latest one (`ports`, `lanes`, `legs`, each with its `gap` to the tariff where there is one); `POST /api/shipments/calibration/adopt` (`mode`, and `port`, or `from` and `to`, or `from`, `port` and `legs: true`) makes a port's means per shipment, a lane's fit, or a lane's legs (their 60th percentiles) the tariff, by a manager. Amounts are kept exactly, to the hundredth. `GET /api/draft` is the draft against the plan in force; `POST /api/draft/publish` takes the `run.id` it showed, so that another run since is not published unseen; `DELETE /api/draft` discards it. `POST /api/scenarios/{id}/publish` and `DELETE /api/scenarios/{id}` do the same of a scenario. What is done to a published plan names the plan it was done on: each of the following sends a `version`, and the request gives it back as `seen` (409 where the plan is another since). `GET /api/flights?day=` is the flights that need an approval, `POST /api/flights/answers` records that an approver was asked of them or how they answered (`state`: `asked`, `approved`, `declined`), and `POST /api/flights/drop` that one is not worth asking for. `GET /api/large-orders?day=` and `POST /api/large-orders/answers` do so of the large orders, each at the quantity seen, and `POST /api/draft/answers` of a draft on hold, `seen` being the `release.subject` of `GET /api/draft`. An approver may answer for themselves whatever their role. `GET /api/manual-orders/item?number=` and `GET /api/manual-orders/quote?day=&item=&warehouse=` are an item's warehouses, figures and routes, and `POST /api/manual-orders` orders it by one of them. `GET /api/loading?day=` is what there is to load; `GET /api/loading/transfers?day=` the transfers between the warehouses, the transfer orders placed and not sent (`open`), what was agreed of them (`agreed`), and each warehouse's trucks by week; `POST /api/loading/settle` fixes PO lines in a `week` counted from the plan's own, 0, or holds them (`"hold": true`) (any line of that loading, or one the latest import has open and not shipped: by sea from a vendor with sailings, or a transfer order between the warehouses; weeks 0 to 52), and `POST /api/loading/release` leaves them to the plan again. Beside its cells (`/api/scenarios/{id}/overlays`, a CSV file as the body of `.../overlays/import`) a scenario takes forecasts (`.../forecasts`, `.../forecasts/recalculate`) and route priorities (`.../route-priorities`), each taken out again by `.../remove`; `GET /api/scenarios/choices` lists what may be entered, `GET /api/forecasts/case` and `GET /api/forecasts/methods` tell what is known of an item first, and `POST /api/forecasts/draft` works a forecast out without keeping it. `GET /api/active-changes` is what published scenarios left in production, and `POST /api/active-changes/end` ends one. `POST /api/backtests` (`{"analysis": "plan"}`, or `consumption` or `safety`; `cutoffs` and `lastCutoff`, a Sunday, if not the usual) is a job as well; once it is over, `GET /api/backtests?job={id}` lists what it made and `GET /api/backtests/{id}` is what it found. `GET /api/calibration` is the safety stock's calibration factors in force (and `stale` once the settings changed since), `POST /api/backtests/{id}/adopt` puts in force those a backtest of the safety stock policies offers, and `POST /api/calibration/end` ends them. `GET /api/customer-types` is the customer types of the latest import with the ranks managers gave them, `POST /api/customer-types` (`customerType`, `rank` 1 to 99, `note`; without `rank` the rank is taken away) changes one, and `GET /api/customer-types/events` is what was changed. `GET /api/safety-suggestions?day=` is the safety stock suggestions of a published plan, and `POST /api/safety-suggestions/accept` (`scenario`, `item`, `warehouse`) puts one into a scenario as a floor or a target service level. Its settings `Qms:Lake` and `Qms:Overrides` name the lake and the decisions' SQLite file, `Qms:Settings` the settings file its runs take. Each request brings an account's token, `Authorization: Bearer <token>` (`qms user token <e-mail>`), and may do what the account's role may.

## Accounts

The pages and the API are for those who have an account. The first is made on the server, which asks for its password; the others can be made on the Accounts page:

```
qms user save <e-mail> --name <name> --role admin
```

Each role may do what the one before it may, and more:

| Role | May |
|---|---|
| viewer | look at every page, and download |
| planner | work on scenarios and try them, decide on orders and place others, settle loadings, export the decided orders for the buyers, leave items out of planning, say which bin codes are no bins and how big bins are, ask approvers and record what they answered by e-mail |
| manager | run a plan, publish or discard it, run a backtest, publish a scenario, end early what one left in force, keep the standing route priorities, the lists of reasons and the words of the exceptions' causes |
| admin | import the warehouse's data, keep the accounts, say who approves what, and from where missing or old data are marked |

To approve is no matter of the role. The Approvers page (or `qms approver`) says who may approve what, up to how much, and how large an order needs it; an approver with an account of the same e-mail approves on the page, in their own name. Nobody approves an order they decided on, or a flight or a plan they asked for, themselves.

Each act is recorded under the e-mail of whoever did it. Passwords and tokens are kept only as hashes. An account retired, or given another password, is refused its next act, and its open pages close within a minute. Five wrong passwords in a row close an account for 15 minutes.

The command line asks nobody: whoever can write the planners' file can do everything, and is recorded by their name on the system. The pages are served over plain HTTP on this machine alone; to open them to others, put them behind HTTPS.

## A test environment

No data of your own? `qms mock` makes an invented business: two years of it (2025-01-01 to 2026-12-31), imported into a lake of its own and planned, in about a minute.

```
dotnet run --project src/QMS.Cli -- mock data/mock
dotnet run --project src/QMS.Web --launch-profile test
```

The pages then open on http://localhost:5081, where anyone may come in as any of the four roles without a password (`Qms:Trial`, for test data only), marked as test data, with their own lake and planners' file; every command takes the environment with `--config data/mock/qms.toml`. Items, names, vendors, customers and orders are made up from a seed (`--seed`, `--scale`, `--as-of`), and the generator (`src/QMS.Mock`) reads no real data. Only the bins' places are real: the coordinates of a warehouse since sold, without its codes; a small regional branch beside it, to switch to on the warehouse page, is made up whole, and is supplied from the main warehouse. It has everything the pages and steps look for (each demand type and plan exception, goods that never fly, containers to fill, replaced items, kits, returns), and what the ERP would not give: STOCK_LEDGER, every movement of the stock.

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
| `src/QMS.Core/Accounts` | who may sign in, the roles and what each may do |
| `src/QMS.Core/Scenarios`, `Runs` | what-if scenarios and what they leave in production; the chain, its settings, a scenario's run and publication |
| `src/QMS.Cli` | the `qms` command |
| `src/QMS.Mock` | the invented business of the test environment |
| `src/QMS.Api` | HTTP API: plans from the lake as Arrow streams, the worklist, decisions |
| `src/QMS.Web` | the planners' pages (Blazor): what they enter and try out, orders to decide on |
| `tests/QMS.Tests` | unit tests, and tests against the stored results of the Python version |
| `archive/python` | the original Python version, kept for reference |
