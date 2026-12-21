# What QMS does

What each part of the plan does, and what the planners see. Back to the [README](../README.md).

## Demand classification

Each item at each warehouse by the shape of its weekly demand (steady, intermittent, burst, trended, seasonal, …) and how active it is; a replaced item's demand counts for its replacement.

## Forecast

A method per demand type: weighted mean, Croston's method, a trend line, a seasonal profile; TSB as an option.

## Safety stock

By demand type and a service level set by the variability of demand, the lead time and the item's cost.

The service level aimed at is set either by a score of the variability of demand, the lead time and the cost, between a least and a most, or by a matrix of classes ([safety.service_levels]): annual usage value A, B, C (Pareto within the warehouse) against variability X, Y, Z (the CV of weekly demand, cut at quantiles of the stocked items' CVs in each run, as spare parts vary far more than the usual fixed limits assume). Cheap items may aim high and dear, erratic ones lower. The backtest's settings record the matrix it was measured with.

The backtest of the safety stock policies also calibrates the formula by group, demand type against lead time (1-4, 5-8, 9 weeks and more): the factor by which the unscaled safety stock covers the demand as often as the group aims at, fitted on all cutoff dates and on the earlier and later halves apart. A factor (0.5 to 2) is offered only to groups of at least 30 items, 15 in each half, whose halves agree within 0.25; the rest say why not. A manager adopts the offered set with one click (the planners' file keeps who and when, from which backtest); it replaces the set before, every later run applies it on top of the safety stock factor, and the plan's parameters record it. A set fitted under other settings is refused, and flagged once the settings change.

Stock health suggests changes item by item, from the latest forecast and safety stock backtest made with the current settings (which keeps each item's cutoff dates, misses and the stock that would have met its target) and the published plan. To raise: of at least 5 cutoff dates, demand not covered more often than the item's target would allow by chance once in a hundred (the binomial tail; at 90 %, 4 of 6 to 9, 5 of 10); the suggestion is a planner's floor of the stock that would have met the target. To lower: a safety stock never needed at 5 or more cutoff dates of an item over stock; the suggestion is a target service level for the item (a scenario cell ITEM_SERVICE.ServiceLevel, whole per cent from 50 to 99, with a reason, valid like a floor, never sent to the ERP) at the lowest in the settings, which comes before the matrix and the score. Items with a floor or target in force, or in a scenario not yet published, are left out. A planner adds a suggestion to a scenario of theirs, its evidence as the note; publishing decides.

A planner may set a floor under an item's safety stock, with a reason: a scenario's cell IWI.WSAFE that, published, holds for 180 days and asks the ERP to hold the same as WSAFE; when it ends, or runs out, the ERP is asked to clear it. The safety stock is the computed one or the floor, whichever is higher, and ITEM_SAFETY says which (SafetySource) and where the floor comes from (FloorSource): a planner's, or a WSAFE in the ERP that no planner has taken over, a value to review. A floor raises the safety stock only: a lower one for statistical reasons is not its job.

## Demand priority

Where supply within the lead time does not meet all that is needed, pegging serves demand by a configurable sequence of keys ([demand_priority] sequence): the netting class (what the plan before committed, new orders, the forecast: `commitment`), the order line's own priority sent by the ERP (DEMANDHISTORY_RAW.ORDER_PRIORITY, 1 the most urgent: `order`), and the rank of its customer's type (CUSTOMER_MASTER.CustomerType, ranked by managers on the Customer priorities page: `customer`); then the earliest needed. A higher priority may take supply that would have met a lower one in time: that order is late, and its causes say it was served after demand of higher priority (PREEMPTED). Demand without a value at a key comes after all that have one, and the next key decides, so a key the ERP does not send changes nothing; the stock the ERP allocated is always served first. Beyond the lead time, demand is served by date. The default sequence is the netting class alone.

## Lead times and ETAs

Transport and prepare times measured from the deliveries, the mode a shipment really came by, freight per route; when each open purchase order line will arrive.

## SmartMRP

What to order now, from which vendor, by sea or by air: planned by the sea's lead time, flying only what would fall short before the sea arrives.

## The planners' own forecasts and new products

In a scenario, for an item, month by month: the same each month, like another item times a ratio, a total spread over the months, or by any of the statistical methods, each shown with how it did on the item's past; worked out, looked at, changed, and taken in place of the statistical one until its last month. A product nobody has ordered yet is planned from such a forecast, with a safety stock by the weeks of the item it is like, until its own orders tell enough.

## Forecast accuracy

Once a month of a planner's forecast is over: was it nearer to what came than the item's history, both as they stood when it was published? By reason and by where the numbers came from; a new product, which has no history, apart.

## Pegging, netting and return to forecast

Which supply meets which demand; the demand told apart by what the plan before committed, and served by that priority where supply is short; what supply commits to each forecast week. Safety stock not there by the end of an item's lead time is an exception with its root causes (a PO line scheduled after the lead time to expedite, a planned order too late, no supply, orders above the forecast, a flight not approved). Supply that no demand within the horizon uses is excess, each with its reason: no demand at all, a planned order's lot size (minimum order quantity or rounding), a new item's PO line, or a PO line or stock beyond what the horizon needs.

## Supply network

Warehouses that supply others (lanes in SUPPLY_LANE) are planned level by level: what a branch needs week by week is demand of the warehouse that sends it, beside its own customers', and leaves by parcel or by truck (2, 4 and 10 t, or whatever the settings name). Goods too long for parcels need a truck whose bed takes them; other goods ride along for nothing, and may leave up to two weeks early for it (CP-SAT). Orders of internal customers (CUSTOMER_MASTER) are no demand to forecast. The safety stock that covers the branch's customers is held once: item by item, either the warehouse that sends holds what the branch does not, and never less than its own customers need, or the branch covers the whole chain.

## Container consolidation

The heavy goods that go by sea, shipped by 20GP container or LCL, each week's lot sized by CP-SAT (OR-Tools) to the least freight and holding. The purchase order lines the vendor has not shipped yet are in the container first: when each is best loaded, and which are long overdue.

## Backtest and simulations

The chain run again at past cuts against the demand that followed, to compare forecast methods (an ML.NET model among them, fed through `Polars.NET.ML`) and safety-stock policies; shipping and consolidation policies played again week by week.

Three of the questions are on the Backtest page, under BI: how far off the plan's own forecast was and how often its safety stock was enough, by demand type and by cut; what consuming the forecast by the known orders adds; and what other safety-stock policies would have covered, and at what stock. A manager starts it, in the background; what it found is kept, with the settings it was made with, for everyone to see. It changes no setting: what did best over one stretch of the past may have done so by chance.

## Inventory plan

The ETAs coming in and the forecast going out over the planning horizon (26 weeks by default), kept by partial week (a week, beginning on any day, cut where a calendar month ends) so that weeks and months both add up from it. The statistics stay weekly; a week is shared by the buckets its days fall in, and a week or month the plan holds only part of (begun before the as-of, or cut by the horizon) is marked incomplete.

## Demand alerts

The items ordered far more, or far less, in the last four weeks than in any four of the year before: who ordered, whether the stock lasts until a new order comes, what is still on order for nothing. And whether the history can be trusted: order lines that fall away altogether, or weeks that hold fewer than the plan published last counted, are lost data before they are lost customers. So are orders that jump from line 1 to line 4. A plan made of such a history is held: no command publishes it until someone entitled to has approved it, for those data alone (`qms release`, the Plan approval page).

## Plans and decisions

Every run's tables are kept by day in an Iceberg lake, drafted, compared and published. The orders proposed are one list: SmartMRP's, with the consolidation's in place of those by sea it replaces, saying what comes early to fill a container. Planners approve, change or reject them once published, each change with a reason, in an append-only SQLite log. What they approved is exported for the buyers (the Order release page, or `qms order export`; Excel, CSV or JSON), each line once, then only what changed or was cancelled. An export is kept as it was, to be downloaded again.

## The planners' pages

`src/QMS.Web` (Blazor on the server) reads the lake with the same LINQ as the chain and records decisions in the planners' file.

The tabs are the work from left to right: Input (what the plan is calculated with), Plan (the run, flagged plans, scenarios and the plan in force), Orders, Loading, Shipments, Order release and BI. At the right are Approvals, the list of everything that waits for one, with its count, and Settings: the lists kept for the work, the accounts and the approvers.

- **Data summary.** Whether the data can be relied on: every table's rows in the source database against those imported and those of the import before, a sudden loss marked; how far orders, deliveries and purchase orders go; order lines and pieces by month and the stock, to hold against an ERP report; and the order records that are no demand, with the reason. From where a loss or old data are marked, an administrator sets there. The data are imported from this page too.
- **Item data.** One item at one warehouse: what the ERP says of it and in which table, its demand by month, how it is classified, its forecast, safety stock and routes, and how the quantity to order follows from them, the forecast that known orders consumed told apart. The same derivation stands in the detail of each order.
- **Calculation parameters.** Each parameter of the calculation, what it controls, its value in the published plan, and where the settings have changed since. Every run keeps the parameters it was made with (`PLAN_PARAMETERS`), drafted and published with the plan.
- **Loading and freight rules.** What the container and truck loading minimize, as a formula, under which conditions, and the prices taken.
- **Freight tariffs.** The charges of each lane (by quantity, or by units chartered whole) and the charges at nodes such as the port: customs clearance, devanning, handling and the delivery on, each a fixed amount per shipment, an amount per chargeable kilogram, a share of the goods value, or a miscellaneous amount. Each lane may have its transit days, which a vendor's route to a warehouse takes (its own lane's, else the lanes to the port and on from it) before the transport days measured from the deliveries. Entered or imported, valid for a period; a plan keeps those it took, and shows where it had to assume one.
- **Scenarios.** Entered one change at a time or from a CSV file, tried, published, and what they left in production ended.
- **Orders.** The orders proposed, why, and what each item's supply meets; approved, changed or rejected one by one or together. Planners can place orders of their own.
- **Loading.** The sailings: how full each is and what it costs, what moving a line to another week would change, and the loading instruction to the vendor. The page follows what is decided on the orders, plans the sailings again on request, and keeps a loading settled with the vendor, which every later run plans around.
- **Shipments.** What really went, by waybill: the international invoices received by EDI or imported (one invoice line a row, the lines of several orders and several invoices to a shipment), the weight the carrier charged by, the containers its bill of lading lists (number, type, seal), their packing lists (each package's dimensions and weights) and links to their documents (invoice, bill of lading, air waybill, anywhere but into the page), beside the ERP's freight invoices, which give a shipment's header and freight only. The charges at the port and of the domestic leg are entered by hand; duties the customs broker pays are kept but are no logistics cost. A shipment cleared at a port without charges there is marked. Loading is the plan of shipments, Shipments the actuals.
- **Loading against actuals** (Shipments). The loadings settled with the vendors against the sea shipments that took their lines, matched by purchase order line (a line split on shipping counts as the line settled): by sailing, the lines shipped in the week agreed, late, early or not at all, what the published plan before the week had the sailing at, and the shipments' weight, freight and port charges; and the lines shipped without a settled loading. and the containers planned against those the bills of lading list.
- **Calibration** (Shipments). The tariffs against what the shipments of the year were charged: the charges at each port by kind (the mean per shipment, and a fit of base and per chargeable kilogram), each lane's international freight (a fit, and the lane's tariff priced on the same shipments), and the days of the legs (to the port, on to the delivery), which a manager can adopt as the lanes' transit days. A tariff more than 20% from the actuals either way is flagged, and so is a charge none of the shipments was charged; a manager can adopt the actuals as the tariff (a lane's fit only where it explains half the freight at least; sea shipments whose freight is more than 20% of the goods value are left out, as in the freight estimates). Where no sea charge per shipment is entered at the port, plans take the means of the shipments billed (three at least) and mark them as derived.
- **Order release.** The decided orders the buyers do not have yet, what is held back and why, and the exports made.
- **Approvals.** Everything that waits for an approval, asked for or not yet, from whom and since when. Each is asked for and answered where it arises:
  - *Flagged plans* (Plan). A plan held because its order history is in doubt.
  - *Air freight* (Orders). Goods that as a rule never fly (too long for air): what would fly were it allowed, who waits, the e-mail that asks for an exception, and whose approval, within their limit, ordered it. `qms approver` keeps who may approve what.
  - *Large orders* (Orders). An order line with more than a million yen (`qms approver threshold`) of replenishment, the pieces beyond those customers wait for, is asked for from its approve button, and reaches the buyers once approved. Several can be asked for in one e-mail and answered at once, the limit being on what they come to together.
- **Demand and forecast accuracy.** The demand alerts, and how the planners' forecasts did.
- **Return to forecast.** For sales: what can be promised week by week, what cannot, and why.
- **Excess.** Stock, PO lines and planned orders no demand within the horizon uses, by reason, at standard cost, with the weeks the item's forecast would take to use them.
- **Stock health.** Each item's stock on hand and on order against its maximum stock: its safety stock and one replenishment cycle's demand at the 90th percentile (`mrp.overstock_quantile`), or the minimum order quantity where larger. Above it is over stock, at standard cost. The cycle is a week, as QMS plans; beside it, the cycle measured from the item's purchase orders of the past year (1 to 13 weeks; 13 where it had none), which shows how much of the over stock the buying rhythm explains (STOCK_HEALTH).
- **Warehouse.** Every bin drawn in three dimensions, each as big as its place among the others says (the Bin master data page puts right what was measured): where the stock lies and of which business line, what is picked most, and which items are ordered together (Louvain communities) yet stored apart. It says what to move: light goods down to where no forklift is needed, heavy ones up to make room, and what is picked often nearer, by the year's orders walked again. It also says where goods without a bin may go, by where goods alike lie (the Bin master data page says which of the ERP's codes are no bins).
- **Network.** Who sends what to whom, and what leaves for the branches each week.

- **Accounts.** For administrators: who may sign in, and as viewer, planner, manager or administrator ([what each may do](usage.md#accounts)).
- **Approvers.** For administrators: who may approve flights and large orders, up to how much, and release a plan in doubt; how large a large order is; and what was changed, by whom.
- **Run and publish.** The plan run as of a day, and its draft set against the published plan, in key figures and table by table, before it is published or discarded. One job runs at a time, whoever started it and from where; everyone sees how far it is, and the page keeps the history of them.
- **Published plan.** The plan in force: its day, who published it and when, its key figures; and below, what published scenarios left active in it, to be ended early.
- **Excluded items.** Goods that pass through the books but never through the warehouse are left out of planning, in one warehouse or all, with a reason: one first sees what stock and open orders nobody would plan any more. They are taken back the same way.
- **Reason codes and exception texts.** The lists planners choose from when they say why, and how the causes of plan exceptions are described to them, kept by a manager.
- **Route priorities.** The standing ones, which every later run ranks routes by before cost and speed, kept by a manager, with a reason. One fed in from the ERP comes first, and the page says which it overrules.
- **Bin master data.** The codes that are no bins, and the types and sizes of bins somebody measured.
