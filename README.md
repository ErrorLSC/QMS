# QMS

QMS is a supply planning system for a spare parts business. From order history, stock, open purchase orders and deliveries it forecasts each item's demand, sets safety stock, predicts when open orders will arrive, and decides what to order next, from which vendor and by which transport mode.

It is written in C# on .NET 11, with [Polars.NET](https://github.com/ErrorLSC/Polars.NET) as its query engine.

![The warehouse week by week: its bins in three dimensions, what came in and went out, and what the plan brings](docs/images/warehouse.png)

*The warehouse week by week: what came in and went out, and how the bins fill and empty as the plan goes.*

![The loading page: a vendor's sailings, how full each is and what it costs, and the instruction to the vendor](docs/images/loading.png)

*The sailings: how full each is and what it costs, and the loading instruction to the vendor.*

## Try it

With the .NET 11 SDK on Linux x64 (other systems: [one line to change](docs/usage.md)), this invents a business, plans it and opens the pages on http://localhost:5081:

```
dotnet run --project src/QMS.Cli -- mock data/mock && dotnet run --project src/QMS.Web --launch-profile test
```

Both pictures show such an invented business. No data of your own are needed.

## LINQ, run by Polars

Queries are written in LINQ over plain C# records and run by the native Polars engine. The tests hold them to it: they assert that a query's plan reads `100% Native Pushdown`.

**What does a route's freight cost?** A base charge and a price per kilogram, fitted by least squares to the route's shipments (from [`FreightCharges.cs`](src/QMS.Core/LeadTime/FreightCharges.cs), shortened):

```csharp
from k in shipments
group k by new { k.SupplierGlobalCode, k.Warehouse, k.TransportMode } into g
where g.Count() >= 3 && g.Max(k => k.Weight) > g.Min(k => k.Weight)
let n = (double)g.Count()
let x = g.Sum(k => k.Weight) ?? 0
let y = g.Sum(k => k.Freight) ?? 0
let xx = g.Sum(k => k.Weight * k.Weight) ?? 0
let xy = g.Sum(k => k.Weight * k.Freight) ?? 0
let slope = (n * xy - x * y) / (n * xx - x * x)
select new { g.Key, CostPerKg = slope, BaseCharge = (y - slope * x) / n };
```

**Which delivery is this customer's order waiting for?** Demand and supply each lie end to end on an axis, and two as-of joins find which lies over which, for every item at once (from [`Pegging.cs`](src/QMS.Core/Demand/Pegging.cs), shortened):

```csharp
var segments =
    from p in demandEnds.Union(supplyEnds)
    let start = ((double?)p.End).Shift(1).Over(p.Item, p.End)
    select new Segment(p.Item, start ?? 0, p.End);

var wanted = segments.JoinAsOf(demand, s => s.End, d => d.End, s => s.Item, d => d.Item,
    (s, d) => new Wanted(s.Item, s.Start, s.End, d == null ? null : d.Ref), strategy: AsofStrategy.Forward);
```

**[Pegging without a loop](docs/pegging.md)** tells the whole story: the business question, the LINQ, and what the engine ran.

C# loops remain where each step needs the result of the one before, as in the week-by-week simulations, and the container loads are a model for OR-Tools' CP-SAT solver.

## More

- [What QMS does](docs/features.md): the plan from demand to orders, and the planners' pages.
- [Running QMS](docs/usage.md): your own data, the commands, the settings, the HTTP API, the layout of the code.
- [What QMS found in Polars.NET](docs/polars-net-findings.md): Polars.NET grew out of QMS, and QMS is where it is tried on real work.

QMS began as a Python and pandas project, which is kept in `archive/python`. The business data it was built on are not part of this repository.

## License

MIT. See [LICENSE](LICENSE).
