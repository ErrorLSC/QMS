using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.LeadTime;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Core.Fcl;

/// <summary>
/// A sea-only item as MRP sees it now: its lane and lead time (<see cref="FclItem"/>), the stock available and on order, the
/// safety stock, what MRP orders of it now (null: by <see cref="Consolidation.Project"/> on this safety stock), of which
/// <paramref name="Bridged"/> flies, and its forecast, step 1 (this week) first. <paramref name="ReadyWeeks"/> after the
/// week it is ordered in, the vendor has it ready to sail.
/// </summary>
public sealed record SeaPlanItem(FclItem Item, double Available, double OnOrder, double Safety, long? NowQty, double[] Forecast, long Bridged = 0, int ReadyWeeks = 0);

/// <summary>
/// A PO line ordered by sea and not shipped yet: cargo the vendor has or makes ready, for the container the new lines fill.
/// <paramref name="Ready"/> is when it is taken to be ready (the day ordered and the item's prepare days), <paramref name="NeededBy"/>
/// the day the first demand pegged to it is needed, <paramref name="SeaDays"/> the days at sea (none known: it cannot be
/// said to have time to wait).
/// </summary>
public sealed record OpenCargo(
    string PONUM, string POLINE, string ITEMNUM, string Warehouse, string VendorCode, double Quantity, double Kg, double Litres, double Value,
    DateOnly Ordered, DateOnly Ready, DateOnly? NeededBy = null, double? SeaDays = null);

/// <summary>
/// A row of CONSOLIDATION_OPEN_PO: an <see cref="OpenCargo"/> and the week it is best loaded: <see cref="Consolidation.Load"/>
/// now, <see cref="Consolidation.Wait"/> for a later week though ready, <see cref="Consolidation.NotReady"/> until then, or
/// <see cref="Consolidation.Stuck"/>: overdue so long that it is not counted on, to ask the vendor about; or
/// <see cref="Consolidation.Held"/>, as settled with the vendor (<see cref="Decisions.LoadingAgreement"/>). The week's containers,
/// kilograms and freight are its vendor's, as in <see cref="ConsolidationLine"/>.
/// </summary>
/// <param name="InTimeWeek">The last week it can sail and meet the first demand pegged to it, the as-of's 0 (negative: past); null where none waits for it.</param>
public sealed record OpenCargoLine(
    string PONUM, string POLINE, string ITEMNUM, string Warehouse, string VendorCode, double Quantity, double Kg, double Value, DateOnly POEntryDate,
    DateOnly ReadyDate, DateOnly? NeededBy, string State, long? ShipWeek, DateOnly? ShipWeekStart, long? WeekContainers, double? WeekKg, double? WeekFreight,
    DateOnly CalcDate, double? Litres = null, long? InTimeWeek = null, string? WeekContainerMix = null);

/// <summary>The new lines and the open PO lines of a consolidation, and the charges its vendors' sailings were planned by.</summary>
public sealed record ConsolidationPlan(List<ConsolidationLine> Lines, List<OpenCargoLine> Open, List<LaneRow> Lanes);

/// <summary>
/// A row of CONSOLIDATION_ORDERS: a sea-only PO line MRP orders now or would order in a coming week (<paramref name="DueWeek"/>),
/// the week to order it in (<paramref name="OrderWeek"/>, 0: now) and the week it sails (<paramref name="ShipWeek"/>: the
/// order's and the weeks the vendor takes to have it ready). <see cref="Consolidation.Due"/> where it is ordered the week
/// it is due, <see cref="Consolidation.Pulled"/> where it comes early to fill a container. The week's containers, kilograms and freight
/// (with the domestic charge) are all its vendor's sailing, the open PO lines loaded with it (<see cref="OpenCargoLine"/>),
/// the same in each of that week's lines; null where the vendor has no sea charges. <paramref name="WeekContainerMix"/>: the
/// week's containers by type ("1 x 40HQ, 1 x 20GP"), null for the days kept before.
/// </summary>
public sealed record ConsolidationLine(
    string ITEMNUM, string Warehouse, string VendorCode, long DueWeek, long ShipWeek, DateOnly ShipWeekStart, string Plan, long OrderQty, double Kg,
    double Litres, double Value, long? WeekContainers, double? WeekKg, double? WeekFreight, DateOnly CalcDate, long OrderWeek = 0, string? WeekContainerMix = null);

/// <summary>What a sailing is charged at the port the warehouses share, for customs clearance and delivery on.</summary>
public static class PortCharges
{
    /// <summary>A sailing's charges where none is entered: customs clearance and delivery, about 30,000-40,000 yen.</summary>
    public const double Assumed = 35_000;

    /// <summary>The sea charges a shipment at the port the tariffs of the day have, else <paramref name="otherwise"/>.</summary>
    public static double Of(Freight.FreightBook? day, double otherwise = Assumed) =>
        day?.ShipmentCharge(Freight.FreightModes.Vessel, Freight.FreightNode.SharedPort) ?? otherwise;
}

/// <summary>
/// How the step consolidates: through a hub's lane or not (the hub by its vendor code or its global code), the port's charge where no tariff has one,
/// the weeks looked ahead, holding, the consolidated items' safety stock as a share of ITEM_SAFETY's, the weeks ready goods
/// may wait at the vendor for a container (<paramref name="MaxWait"/>), and the days past ready after which a PO line not shipped
/// is not counted on (<paramref name="StuckDays"/>; of the hub's sea lines shipped, 95 in 100 left within 35), and the
/// loadings settled with the vendors (<paramref name="Agreed"/>), which the rest is planned around; and the freight tariffs the
/// planners keep (<paramref name="Freight"/>), whose sea charges come before those fitted to the invoices, and whose containers
/// are the lanes' (without any, a <see cref="ContainerType.Standard"/> at what 7.5 t cost by LCL).
/// </summary>
public sealed record ConsolidationSettings(
    string? Hub = null, double Domestic = PortCharges.Assumed, int Horizon = 8, Holding? Holding = null, double SafetyScale = 1,
    CargoRules? Cargo = null, ForecastParams? Forecast = null, MrpParams? Mrp = null, int MaxWait = 2, int StuckDays = 35,
    IReadOnlyList<Decisions.LoadingAgreement>? Agreed = null, Freight.FreightBook? Freight = null, Shipments.KeptShipments? Shipments = null);

/// <summary>
/// SmartMRP's sea-only orders consolidated: the lines it orders now and those it would order in the coming weeks, each
/// vendor's shipped by <see cref="LotSizing.SolveByDue"/>, so that lines due later come now where they fill a container.
/// </summary>
/// <remarks>
/// <para>
/// The coming orders are MRP's own (<see cref="Mrp"/>), the forecast coming true: in week j the stock available and on
/// order, with the orders before and less the forecast of the weeks before, against the forecast over the lead time from
/// week j and the safety stock; an order makes up the difference, the MOQ at least. Week 0's is what MRP orders now, less
/// what SmartMRP flies of it (its Bridge lines in SMART_MRP_ORDERS: so <c>mrp</c> runs first). Only
/// the lines of order week 0 are to be ordered; the rest is planned again next week.
/// </para>
/// <para>
/// Weeks of the lot sizing are sailings. A line ordered in week j can sail in week j and the weeks its vendor needs to have
/// it ready, so lines ordered together do not all sail together: one ready slowly is ordered before one ready fast for the
/// same container. The vendor's PO lines not shipped yet are in the container too (<see cref="OpenCargo"/>): each leaves when ready,
/// or waits for a later sailing where that saves freight, some weeks at most and never past what its first demand allows.
/// So only what they leave empty is filled with lines due later. Which goods really share a container is the vendor's to confirm:
/// the data hold neither a ready date nor a container.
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

    /// <summary>CONSOLIDATION_OPEN_PO, the open PO lines of the sailings, and what is to be done with each.</summary>
    public const string OpenName = "CONSOLIDATION_OPEN_PO";
    public const string Load = "Load", Wait = "Wait", NotReady = "NotReady", Stuck = "Stuck", Held = "Held";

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

    /// <summary>The lines of <paramref name="items"/> over the horizon, each vendor's shipped by its lane in <paramref name="lanes"/>, with nothing on order.</summary>
    public static List<ConsolidationLine> Plan(
        IReadOnlyList<SeaPlanItem> items, IReadOnlyDictionary<string, Lane> lanes, DateOnly asOf, int horizon = 8, Holding? holding = null, MrpParams? mrp = null) =>
        Plan(items, [], lanes, asOf, new ConsolidationSettings(Horizon: horizon, Holding: holding, Mrp: mrp)).Lines;

    /// <summary>The week, from the as-of's (0), that <paramref name="day"/> is in; before it, negative.</summary>
    public static int WeekOf(DateOnly day, DateOnly asOf) => (int)Math.Floor((day.DayNumber - WeeklyDemand.MondayOf(asOf).DayNumber) / 7.0);

    /// <summary>
    /// The lines of <paramref name="items"/> over the horizon, each vendor's shipped by its lane in <paramref name="lanes"/>
    /// together with its <paramref name="open"/> PO lines not shipped yet.
    /// </summary>
    public static ConsolidationPlan Plan(
        IReadOnlyList<SeaPlanItem> items, IReadOnlyList<OpenCargo> open, IReadOnlyDictionary<string, Lane> lanes, DateOnly asOf, ConsolidationSettings settings)
    {
        Holding holding = settings.Holding ?? new();
        DateOnly monday = WeeklyDemand.MondayOf(asOf);
        // The last line due is ready some weeks after the horizon.
        int sailings = settings.Horizon + (items.Count == 0 ? 0 : items.Max(p => p.ReadyWeeks));
        // Settled with the vendor: the week it sails, or held. One whose week has passed with the line here counts no more.
        Dictionary<(string, string), DateOnly?> agreed = (settings.Agreed ?? []).Where(a => a.ShipWeekStart is not DateOnly w || w >= monday).ToDictionary(a => (a.PONUM, a.POLINE), a => a.ShipWeekStart);
        int? Settled(OpenCargo o) => agreed.GetValueOrDefault((o.PONUM, o.POLINE)) is DateOnly w ? WeekOf(w, asOf) : null;
        bool IsHeld(OpenCargo o) => agreed.TryGetValue((o.PONUM, o.POLINE), out DateOnly? w) && w == null;
        sailings = Math.Max(sailings, open.Max(Settled) + 1 ?? 0);
        bool IsStuck(OpenCargo o) => Settled(o) == null && !IsHeld(o) && asOf.DayNumber - o.Ready.DayNumber > settings.StuckDays;
        bool IsFar(OpenCargo o) => Settled(o) == null && !IsHeld(o) && !IsStuck(o) && WeekOf(o.Ready, asOf) >= sailings;
        // Not past the last sailing that brings it in time; without days at sea, nobody knows which that is: when it is ready.
        int? InTime(OpenCargo o) => o.NeededBy is not DateOnly need ? null
            : o.SeaDays is double days ? WeekOf(need.AddDays(-(int)Math.Ceiling(days)), asOf) : Math.Max(WeekOf(o.Ready, asOf), 0);
        List<ConsolidationLine> rows = [];
        List<OpenCargoLine> loads = [];

        var news = items.SelectMany(p => Projected(p, settings.Horizon, settings.Mrp).Select(o => (p.Item, p.ReadyWeeks, o.Due, o.Quantity))).ToLookup(l => l.Item.VendorCode);
        foreach (string vendor in news.Select(g => g.Key).Union(open.Select(o => o.VendorCode)))
        {
            var lines = news[vendor].ToList();
            List<OpenCargo> ordered = [.. open.Where(o => o.VendorCode == vendor && !IsHeld(o) && !IsStuck(o) && !IsFar(o))];
            List<CargoLine> cargo =
            [
                .. lines.Select((l, i) => new CargoLine(
                    $"{i}", l.Quantity * l.Item.GrossKg, l.Quantity * l.Item.Litres, l.Quantity * l.Item.Value, l.Due + l.ReadyWeeks, l.ReadyWeeks)),
                .. ordered.Select(o =>
                {
                    if (Settled(o) is int week) return new CargoLine($"{o.PONUM}|{o.POLINE}", o.Kg, o.Litres, o.Value, week, week, Ordered: true);
                    int ready = Math.Max(WeekOf(o.Ready, asOf), 0);
                    int inTime = InTime(o) ?? int.MaxValue;
                    return new CargoLine($"{o.PONUM}|{o.POLINE}", o.Kg, o.Litres, o.Value, Math.Max(Math.Min(ready + settings.MaxWait, inTime), ready), ready, Ordered: true);
                }),
            ];
            LotPlan? plan = lanes.TryGetValue(vendor, out Lane? rates) ? LotSizing.SolveByDue(cargo, sailings, rates, holding, work: 30) : null;
            ShipWeek? Sailing(int week) => plan?.Weeks.FirstOrDefault(w => w.Week == week);
            for (int i = 0; i < lines.Count; i++)
            {
                var (item, readyWeeks, due, quantity) = lines[i];
                int ship = plan?.LineWeeks[i] ?? due + readyWeeks, order = ship - readyWeeks;
                ShipWeek? week = Sailing(ship);
                rows.Add(new(
                    item.ITEMNUM, item.Warehouse, item.VendorCode, due, ship, monday.AddDays(7 * ship), order < due ? Pulled : Due, quantity,
                    cargo[i].Kg, cargo[i].Litres, cargo[i].Value, week?.Containers, week?.Kg, week?.Freight, asOf, order, week?.Mix));
            }
            for (int i = 0; i < ordered.Count; i++)
            {
                int ready = Math.Max(WeekOf(ordered[i].Ready, asOf), 0), ship = plan?.LineWeeks[lines.Count + i] ?? cargo[lines.Count + i].EarliestWeek;
                loads.Add(Row(ordered[i], ship == 0 ? Load : ship > ready ? Wait : NotReady, ship, Sailing(ship)));
            }
        }
        loads.AddRange(open.Where(IsStuck).Select(o => Row(o, Stuck, null, null)));
        loads.AddRange(open.Where(IsHeld).Select(o => Row(o, Held, null, null)));
        loads.AddRange(open.Where(IsFar).Select(o => Row(o, NotReady, null, null)));
        return new(
            [.. rows.OrderBy(r => r.VendorCode).ThenBy(r => r.OrderWeek).ThenBy(r => r.Warehouse).ThenBy(r => r.ITEMNUM).ThenBy(r => r.DueWeek)],
            [.. loads.OrderBy(r => r.VendorCode).ThenBy(r => r.ShipWeek ?? long.MaxValue).ThenBy(r => r.PONUM, StringComparer.Ordinal).ThenBy(r => r.POLINE, StringComparer.Ordinal)],
            [
                .. from v in rows.Select(r => r.VendorCode).Union(loads.Select(l => l.VendorCode)).Order(StringComparer.Ordinal)
                   where lanes.ContainsKey(v)
                   let l = lanes[v]
                   select new LaneRow(
                       v, l.LclBase, l.LclPerTon, l.Container.Price, l.Container.Kg, l.Container.Litres, l.Domestic, asOf,
                       holding.StoragePerM3Week, holding.CapitalPerYear, holding.MaxEarlyWeeks, settings.MaxWait, sailings, l.ContainerText()),
            ]);

        OpenCargoLine Row(OpenCargo o, string state, int? ship, ShipWeek? week) => new(
            o.PONUM, o.POLINE, o.ITEMNUM, o.Warehouse, o.VendorCode, o.Quantity, o.Kg, o.Value, o.Ordered, o.Ready, o.NeededBy, state, ship,
            ship is int s ? monday.AddDays(7 * s) : null, week?.Containers, week?.Kg, week?.Freight, asOf, o.Litres, InTime(o), week?.Mix);
    }
}

/// <summary>What SmartMRP flies of an item now.</summary>
public sealed record Bridged(string ITEMNUM, string Warehouse, long OrderQty);

/// <summary>CONSOLIDATION_ORDERS, a snapshot replaced on each run (see <see cref="Consolidation"/>).</summary>
public static class ConsolidationTable
{
    /// <summary>The columns that identify a row: a line by the week it is due.</summary>
    public static readonly string[] Key = ["ITEMNUM", "Warehouse", "DueWeek"];

    /// <summary>The columns that identify a row of CONSOLIDATION_OPEN_PO: a PO line.</summary>
    public static readonly string[] OpenKey = ["PONUM", "POLINE"];

    /// <summary>
    /// Consolidates as of <paramref name="asOf"/>: the classification, forecast and safety stock stored, the stock, the
    /// lead-time tables, the sea freight fitted with every warehouse one port, the vendors' open PO lines not shipped yet
    /// and what they are pegged to; the rows put in place of both tables', and what is
    /// ordered now in place of SmartMRP's lines by sea in the orders proposed (<see cref="ProposedOrders"/>).
    /// </summary>
    public static (TableReplacement Replaced, TableReplacement Open, TableReplacement Proposed, TableReplacement Lanes, ConsolidationPlan Plan) Update(ITableStore store, DateOnly asOf, ConsolidationSettings? settings = null)
    {
        ConsolidationSettings s = settings ?? new();
        int planning = (s.Forecast ?? new()).HorizonWeeks;
        if (s.Horizon > planning)
            throw new ArgumentException($"Consolidation looks {s.Horizon} weeks ahead, past the planning horizon of {planning} weeks ([forecast] horizon_weeks).", nameof(settings));
        TableReplacement? replaced = null, loaded = null, proposed = null, charged = null;
        ConsolidationPlan? result = null;
        store.Step(() =>
        {
            using Sources source = new(store);
            IQueryable<DemandLine> lines = source.Lines();
            IQueryable<Replacement> replacements = source.Replacements();
            IQueryable<WarehouseOrdering> orderings = source.Orderings();
            IQueryable<VendorGlobalCode> codes = source.VendorCodes();
            IQueryable<DemandClass> kinds = source.Table(DemandTypeTable.Name).AsQueryable<DemandClass>();
            using DataFrame forecast = PlannedForecast.Planned(source, asOf, s.Forecast).ToDataFrame(); // as MRP planned it
            RouteMasters masters = source.Routes(s.Cargo ?? CargoRules.None);

            // As the mrp step took them: where no sea charge is entered at the port, that derived from the shipments.
            Freight.FreightBook? book = s.Freight == null ? null : Shipments.Calibration.Freight(s.Freight, s.Shipments ?? Shipments.KeptShipments.None, store, asOf);
            double domestic = PortCharges.Of(book?.On(asOf), s.Domestic);
            Dictionary<string, Lane> lanes = Tariffed(FclSimulation.Lanes(
                    FreightCharges.Of(source.Invoices(port: true), source.Rates(), codes, asOf))
                .ToDictionary(l => l.Key, l => l.Value with { Domestic = domestic }), book?.On(asOf), domestic);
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
            string[] vendors = [.. items.Select(i => i.VendorCode).Distinct()];
            List<OpenLine> waiting =
            [
                .. source.OpenLines().Where(l => l.TransportMode == TransportModes.Vessel && l.InTransitQty == 0 && l.RemainingQty > 0).ToList()
                    .Where(l => vendors.Contains(l.VendorCode)),
            ];
            // The vendor's days to have an item ready, as the routes' lead times take them.
            Dictionary<ItemSupply, double> ready = RouteLeadTimes.Prepare(
                    items.Select(i => new ItemSupply(i.ITEMNUM, i.VendorCode, i.Warehouse))
                        .Concat(waiting.Select(l => new ItemSupply(l.ITEMNUM, l.VendorCode, l.Warehouse))).Distinct().AsPolarsQueryable(),
                    masters.Prepare, masters.PrepareOverrides)
                .ToList().ToDictionary(p => new ItemSupply(p.ITEMNUM, p.VendorCode, p.Warehouse), p => Math.Ceiling(p.Days ?? 0));
            List<OpenCargo> open = Open(waiting, ready, source, masters, s.Cargo ?? CargoRules.None);

            List<SeaPlanItem> planned =
            [
                .. from i in items
                   where orders.ContainsKey((i.ITEMNUM, i.Warehouse))
                   let o = orders[(i.ITEMNUM, i.Warehouse)]
                   // With the safety stock scaled, MRP's order now is no longer the one to take: it is projected anew.
                   select new SeaPlanItem(
                       i, o.AvailableStock, o.InTransitStock, o.FinalSafetyStock * s.SafetyScale, s.SafetyScale == 1 ? o.RecommendedQty : null,
                       [.. weeks[new ItemPlace(i.ITEMNUM, i.Warehouse)]], flown.GetValueOrDefault((i.ITEMNUM, i.Warehouse)),
                       Consolidation.WeekOf(asOf.AddDays((int)ready[new(i.ITEMNUM, i.VendorCode, i.Warehouse)]), asOf)),
            ];
            result = Consolidation.Plan(planned, open, lanes, asOf, s);
            using DataFrame frame = DataFrame.From<ConsolidationLine>(result.Lines), loads = DataFrame.From<OpenCargoLine>(result.Open);
            replaced = store.Replace(Consolidation.Name, frame, new(Key));
            loaded = store.Replace(Consolidation.OpenName, loads, new(OpenKey));
            using DataFrame charges = DataFrame.From<LaneRow>(result.Lanes);
            charged = store.Replace(Loading.Lanes, charges, new(Loading.LaneKey));

            IQueryable<SmartOrder> mrp = source.Table(MrpTable.Name).AsQueryable<SmartOrder>();
            using DataFrame theirs = ProposedOrders.FromMrp(mrp, ProposedOrders.Items(result, asOf).AsPolarsQueryable()).ToDataFrame();
            using DataFrame ours = DataFrame.From<ProposedOrder>(ProposedOrders.FromConsolidation(result, items, orders, mrp.ToList(), lanes, asOf));
            using DataFrame proposals = DataFrame.Concat([theirs, ours]);
            proposed = store.Replace(ProposedOrders.Name, proposals, new(ProposedOrders.Key));
        });
        return (replaced!, loaded!, proposed!, charged!, result!);
    }

    /// <summary>
    /// The sea lanes as the planners' tariffs have them: a vendor's own, else the one from anywhere, in the place of the charges
    /// fitted to its invoices; a vendor with a charge by quantity of its own and no invoices has a lane by it. The lane charters
    /// every container its tariffs have; without any, a <see cref="ContainerType.Standard"/> at what 7.5 t cost by its LCL.
    /// </summary>
    public static Dictionary<string, Lane> Tariffed(Dictionary<string, Lane> fitted, Freight.FreightBook? book, double domestic)
    {
        if (book == null || book.IsEmpty) return fitted;
        const string Sea = Freight.FreightModes.Vessel;
        Freight.FreightNode port = Freight.FreightNode.SharedPort;
        Dictionary<string, Lane> lanes = [];
        IEnumerable<string> vendors = fitted.Keys
            .Union(book.Rates.Where(r => r.Mode == Sea && r.From.Kind == Freight.FreightNode.Vendor && !r.From.IsAny && r.To == port).Select(r => r.From.Code)).Distinct();
        foreach (string vendor in vendors)
        {
            Freight.FreightNode from = new(Freight.FreightNode.Vendor, vendor);
            Freight.FreightRate? rate = book.Rate(Sea, from, port);
            Lane? lane = fitted.GetValueOrDefault(vendor);
            // Without invoices, only a charge of its own makes a lane: the one from any vendor stands for those that have one.
            if (lane == null && rate?.From != from) continue;
            lane ??= new(0, 0, 0, Domestic: domestic);
            if (rate != null)
                lane = lane with { LclBase = rate.Base, LclPerTon = rate.PerTon, Containers = [new ContainerType(ContainerType.Standard, rate.Base + rate.PerTon * 7.5)] };
            if (book.UnitsOf(Sea, from, port) is { Count: > 0 } containers)
                lane = lane with { Containers = [.. containers.Select(c => new ContainerType(c.Unit, c.Price, (long)Math.Round(c.Kg), (long)Math.Round(c.Litres)))] };
            lanes[vendor] = lane;
        }
        return lanes;
    }

    /// <summary>
    /// The open PO lines as cargo: their weight, when they are taken to be ready, and when the first order, forecast week or
    /// allocated stock pegged to them is needed (PEGGING, of the MRP run before). Safety stock is not a day to be in time for.
    /// </summary>
    private static List<OpenCargo> Open(
        List<OpenLine> lines, IReadOnlyDictionary<ItemSupply, double> ready, Sources source, RouteMasters masters, CargoRules rules)
    {
        Dictionary<string, ItemCargo> goods = Cargo.Of(source.Goods(), rules).ToList().ToDictionary(g => g.ITEMNUM);
        Dictionary<(string, string), double?> sea = RouteLeadTimes.Transport(
                lines.Select(l => new VendorLane(l.VendorCode, l.TransportMode, l.Warehouse)).Distinct().AsPolarsQueryable(), masters.Transport, masters.Vendors, masters.Overrides, masters.Lanes)
            .ToList().ToDictionary(t => (t.VendorCode, t.Warehouse), t => t.Days);
        Dictionary<string, DateOnly> needed = (
                from p in source.Table(Pegging.Name).AsQueryable<Peg>()
                where p.SupplyKind == Pegging.PoLine && p.NeedDate != null
                    && (p.DemandKind == Pegging.Order || p.DemandKind == Pegging.Forecast || p.DemandKind == Pegging.Allocated)
                group p.NeedDate!.Value by p.SupplyRef into g
                select new PoNeed(g.Key, g.Min())).ToList()
            .ToDictionary(n => n.SupplyRef, n => n.NeedDate);
        return
        [
            .. from l in lines
               let g = goods.GetValueOrDefault(l.ITEMNUM)
               select new OpenCargo(
                   l.PONUM, l.POLINE, l.ITEMNUM, l.Warehouse, l.VendorCode, l.RemainingQty, l.RemainingQty * (g?.GrossKg ?? 0), l.RemainingQty * (g?.Litres ?? 0),
                   l.RemainingQty * (g?.Cost ?? 0), l.POEntryDate, l.POEntryDate.AddDays((int)ready[new(l.ITEMNUM, l.VendorCode, l.Warehouse)]),
                   needed.TryGetValue(l.PONUM + "|" + l.POLINE, out DateOnly day) ? day : null, sea.GetValueOrDefault((l.VendorCode, l.Warehouse))),
        ];
    }

    private sealed record PoNeed(string SupplyRef, DateOnly NeedDate);
}
