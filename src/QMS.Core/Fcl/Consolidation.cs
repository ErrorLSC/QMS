using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.LeadTime;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Core.Fcl;

/// <summary>
/// A sea-only item as MRP sees it now: its lane and lead time (<see cref="FclItem"/>), the stock available and on order, the
/// safety stock, what MRP orders of it now (null: by <see cref="Consolidation.Project"/> on this safety stock), of which
/// <paramref name="Bridged"/> flies, and its forecast, step 1 (this week) first.
/// </summary>
public sealed record SeaPlanItem(FclItem Item, double Available, double OnOrder, double Safety, long? NowQty, double[] Forecast, long Bridged = 0);

/// <summary>
/// A row of CONSOLIDATION_ORDERS: a sea-only PO line MRP orders now or would order in a coming week, and the week the lot
/// sizing ships it in (0: order now). <see cref="Consolidation.Due"/> where it ships the week it is due,
/// <see cref="Consolidation.Pulled"/> where it comes early to fill a box. The week's boxes, kilograms and freight (with the
/// domestic charge) are its vendor's, the same in each of that week's lines; null where the vendor has no sea charges.
/// </summary>
public sealed record ConsolidationLine(
    string ITEMNUM, string Warehouse, string VendorCode, long DueWeek, long ShipWeek, DateOnly ShipWeekStart, string Plan, long OrderQty, double Kg,
    double Litres, double Value, long? WeekBoxes, double? WeekKg, double? WeekFreight, DateOnly CalcDate);

/// <summary>
/// How the step consolidates: through a hub's lane or not (the hub by its vendor code or its global code), the box price (else what 7.5 t cost by LCL), the domestic charge,
/// the weeks looked ahead, holding, and the consolidated items' safety stock as a share of ITEM_SAFETY's.
/// </summary>
public sealed record ConsolidationSettings(
    string? Hub = null, double? BoxPrice = null, double Domestic = 35_000, int Horizon = 8, Holding? Holding = null, double SafetyScale = 1,
    CargoRules? Cargo = null, ForecastParams? Forecast = null, MrpParams? Mrp = null);

/// <summary>
/// SmartMRP's sea-only orders consolidated: the lines it orders now and those it would order in the coming weeks, each
/// vendor's shipped by <see cref="LotSizing.SolveByDue"/>, so that lines due later come now where they fill a box.
/// </summary>
/// <remarks>
/// <para>
/// The coming orders are MRP's own (<see cref="Mrp"/>), the forecast coming true: in week j the stock available and on
/// order, with the orders before and less the forecast of the weeks before, against the forecast over the lead time from
/// week j and the safety stock; an order makes up the difference, the MOQ at least. Week 0's is what MRP orders now, less
/// what SmartMRP flies of it (its Bridge lines in SMART_MRP_ORDERS: so <c>mrp</c> runs first). Only
/// week 0's shipments are to be ordered; the rest is planned again next week.
/// </para>
/// <para>
/// The items are those of the consolidated business lines (<see cref="CargoRules"/>) with a sea route, on their vendor's lane or a hub's
/// (<see cref="FclSimulation.Items"/>), planned by that lane's lead time.
/// </para>
/// </remarks>
public static class Consolidation
{
    public const string Name = "CONSOLIDATION_ORDERS";
    public const string Due = "Due", Pulled = "Pulled";

    /// <summary>The lines MRP would order of each item over the <paramref name="horizon"/>: the week each is due and its quantity.</summary>
    public static List<(int Due, long Quantity)> Projected(SeaPlanItem p, int horizon, MrpParams? mrp = null) =>
        Project(p.Available + p.OnOrder, p.Safety, p.Forecast, RouteSimulation.WeeksOf(p.Item.SeaLead), p.Item.Moq, horizon, p.NowQty, p.Bridged, p.Item.Lots, mrp);

    /// <summary>
    /// MRP's orders (<see cref="Mrp"/>) week by week from a <paramref name="position"/> (available and on order), the
    /// forecast coming true: in week j, the forecast over the lead time from week j and the safety stock, less the position
    /// with the orders before and less the forecast of the weeks before; an order makes up the difference as MRP orders it
    /// (<see cref="Mrp.Quantity"/>: the MOQ, the lot size). With <paramref name="now"/>, week 0's order is that (MRP's own),
    /// of which <paramref name="bridged"/> flies.
    /// </summary>
    public static List<(int Due, long Quantity)> Project(
        double position, double safety, double[] forecast, int leadWeeks, long moq, int horizon, long? now = null, long bridged = 0, long lots = 1,
        MrpParams? mrp = null)
    {
        List<(int, long)> orders = [];
        for (int j = 0; j < horizon; j++)
        {
            long quantity;
            if (j == 0 && now is long given) quantity = Math.Max(given, 0);
            else
            {
                double net = RouteSimulation.Over(forecast, j + 1, j + leadWeeks) + safety - (position - RouteSimulation.Over(forecast, 1, j));
                quantity = Mrp.Quantity(net, moq, lots, mrp);
            }
            if (quantity <= 0) continue;
            long bySea = j == 0 ? quantity - bridged : quantity;
            if (bySea > 0) orders.Add((j, bySea));
            position += quantity;
        }
        return orders;
    }

    /// <summary>The lines of <paramref name="items"/> over the horizon, each vendor's shipped by its lane in <paramref name="lanes"/>.</summary>
    public static List<ConsolidationLine> Plan(
        IReadOnlyList<SeaPlanItem> items, IReadOnlyDictionary<string, Lane> lanes, DateOnly asOf, int horizon = 8, Holding? holding = null, MrpParams? mrp = null)
    {
        holding ??= new();
        DateOnly monday = WeeklyDemand.MondayOf(asOf);
        List<ConsolidationLine> rows = [];
        foreach (var lane in items.SelectMany(p => Projected(p, horizon, mrp).Select(o => (p.Item, o.Due, o.Quantity))).GroupBy(l => l.Item.VendorCode))
        {
            var lines = lane.ToList();
            List<CargoLine> cargo = [.. lines.Select((l, i) => new CargoLine($"{i}", l.Quantity * l.Item.GrossKg, l.Quantity * l.Item.Litres, l.Quantity * l.Item.Value, l.Due))];
            LotPlan? plan = lanes.TryGetValue(lane.Key, out Lane? rates) ? LotSizing.SolveByDue(cargo, horizon, rates, holding, seconds: 30) : null;
            for (int i = 0; i < lines.Count; i++)
            {
                var (item, due, quantity) = lines[i];
                int ship = plan?.LineWeeks[i] ?? due;
                ShipWeek? week = plan?.Weeks.FirstOrDefault(w => w.Week == ship);
                rows.Add(new(
                    item.ITEMNUM, item.Warehouse, item.VendorCode, due, ship, monday.AddDays(7 * ship), ship < due ? Pulled : Due, quantity,
                    cargo[i].Kg, cargo[i].Litres, cargo[i].Value, week?.Boxes, week?.Kg, week?.Freight, asOf));
            }
        }
        return [.. rows.OrderBy(r => r.VendorCode).ThenBy(r => r.ShipWeek).ThenBy(r => r.Warehouse).ThenBy(r => r.ITEMNUM).ThenBy(r => r.DueWeek)];
    }
}

/// <summary>What SmartMRP flies of an item now.</summary>
public sealed record Bridged(string ITEMNUM, string Warehouse, long OrderQty);

/// <summary>CONSOLIDATION_ORDERS, a snapshot replaced on each run (see <see cref="Consolidation"/>).</summary>
public static class ConsolidationTable
{
    /// <summary>The columns that identify a row: a line by the week it is due.</summary>
    public static readonly string[] Key = ["ITEMNUM", "Warehouse", "DueWeek"];

    internal const string Create = $"""
        CREATE TABLE IF NOT EXISTS {Consolidation.Name} (
            ITEMNUM VARCHAR NOT NULL, Warehouse VARCHAR NOT NULL, VendorCode VARCHAR NOT NULL, DueWeek BIGINT NOT NULL, ShipWeek BIGINT NOT NULL,
            ShipWeekStart DATE NOT NULL, Plan VARCHAR NOT NULL, OrderQty BIGINT NOT NULL, Kg DOUBLE NOT NULL, Litres DOUBLE NOT NULL, Value DOUBLE NOT NULL,
            WeekBoxes BIGINT, WeekKg DOUBLE, WeekFreight DOUBLE, CalcDate DATE NOT NULL,
            PRIMARY KEY (ITEMNUM, Warehouse, DueWeek))
        """;

    /// <summary>
    /// Consolidates as of <paramref name="asOf"/>: the classification, forecast and safety stock stored, the stock, the
    /// lead-time tables and the sea freight fitted with every warehouse one port; the rows put in place of the table's.
    /// </summary>
    public static (TableReplacement Replaced, List<ConsolidationLine> Lines) Update(ITableStore store, DateOnly asOf, ConsolidationSettings? settings = null)
    {
        ConsolidationSettings s = settings ?? new();
        TableReplacement? replaced = null;
        List<ConsolidationLine> rows = [];
        store.Step(() =>
        {
            using Sources source = new(store);
            IQueryable<DemandLine> lines = source.Lines();
            IQueryable<Replacement> replacements = source.Replacements();
            IQueryable<WarehouseOrdering> orderings = source.Orderings();
            IQueryable<VendorGlobalCode> codes = source.VendorCodes();
            IQueryable<DemandClass> kinds = source.Table(DemandTypeTable.Name).AsQueryable<DemandClass>();
            using DataFrame forecast = DemandForecast.Weeks(
                lines, replacements, kinds.Select(c => new DemandKind(c.ITEMNUM, c.Warehouse, c.DemandType, c.ActivityLevel)), asOf, s.Forecast).ToDataFrame();
            RouteMasters masters = source.Routes();

            Dictionary<string, Lane> lanes = FclSimulation.Lanes(
                    FreightCharges.Of(source.Invoices(port: true), source.Rates(), codes, asOf))
                .ToDictionary(l => l.Key, l => l.Value with { Domestic = s.Domestic, BoxPrice = s.BoxPrice ?? l.Value.BoxPrice });
            string? hub = s.Hub == null ? null : FclSimulation.ResolveHub(s.Hub, codes, lanes);

            List<FclItem> items = FclSimulation.Items(
                kinds.Select(c => new ItemPlace(c.ITEMNUM, c.Warehouse)), masters, source.Goods(), orderings, s.Cargo ?? CargoRules.None, hub)
                .ToList();
            IQueryable<OrderLead> leads = items
                .Select(i => new OrderLead(i.ITEMNUM, i.Warehouse, i.SeaLead, RouteSimulation.WeeksOf(i.SeaLead), TransportModes.Vessel)).AsPolarsQueryable();
            Dictionary<(string, string), MrpOrder> orders = Mrp.Orders(
                    lines, replacements, kinds, forecast.AsQueryable<ForecastWeek>(),
                    source.Table(SafetyTable.Name).AsQueryable<ItemSafety>(), source.Descriptions(), orderings,
                    source.Stock(), leads, SmartMrp.Algorithm, asOf, s.Mrp)
                .ToList().ToDictionary(o => (o.ITEMNUM, o.Warehouse));
            ILookup<ItemPlace, double> weeks = DemandForecast.ByItem(forecast.AsQueryable<ForecastWeek>());

            Dictionary<(string, string), long> flown = source.Bridges().ToList().ToDictionary(b => (b.ITEMNUM, b.Warehouse), b => b.OrderQty);
            List<SeaPlanItem> planned =
            [
                .. from i in items
                   where orders.ContainsKey((i.ITEMNUM, i.Warehouse))
                   let o = orders[(i.ITEMNUM, i.Warehouse)]
                   // With the safety stock scaled, MRP's order now is no longer the one to take: it is projected anew.
                   select new SeaPlanItem(
                       i, o.AvailableStock, o.InTransitStock, o.FinalSafetyStock * s.SafetyScale, s.SafetyScale == 1 ? o.RecommendedQty : null,
                       [.. weeks[new ItemPlace(i.ITEMNUM, i.Warehouse)]], flown.GetValueOrDefault((i.ITEMNUM, i.Warehouse))),
            ];
            rows = Consolidation.Plan(planned, lanes, asOf, s.Horizon, s.Holding, s.Mrp);
            using DataFrame frame = rows.AsPolarsQueryable().ToDataFrame();
            replaced = store.Replace(Consolidation.Name, frame, new(Key));
        });
        return (replaced!, rows);
    }
}
