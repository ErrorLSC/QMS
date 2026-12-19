using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.LeadTime;

namespace QMS.Core.Route;

/// <summary>
/// An item at a warehouse with a route by sea and one by another mode: the best sea route (the cheapest, then the
/// quicker) and the quickest other one, their days and freight per shipment (base plus per kilogram times the piece's
/// <paramref name="Weight"/> and the quantity, null where not known), the least it is ordered in, and the lead time its
/// safety stock is computed for (the route it is planned by: its sea route's, as SmartMRP plans an item with one).
/// </summary>
public sealed record SimItem(
    string ITEMNUM, string Warehouse, long SeaLead, double? SeaBase, double? SeaPerKg, string FastMode, long FastLead, double? FastBase, double? FastPerKg,
    double? Weight, long Moq, long PlanLead = 7);

/// <summary>When to order and by which route.</summary>
public enum ShipPolicy
{
    /// <summary>Planned by the quickest route's lead time, shipped by it.</summary>
    Fast,

    /// <summary>Planned by the sea's lead time, shipped by sea.</summary>
    Sea,

    /// <summary>Planned by the sea's lead time, shipped by sea; what falls short of the safety stock before the sea comes flies.</summary>
    SeaFirst,
}

/// <summary>An item's plan at a cut: its forecast for the weeks after (step 1 first) and its safety stock.</summary>
public sealed record WeekPlan(double[] Forecast, double Safety);

/// <summary>
/// What a policy came to over the weeks measured: demand and what of it the stock served, the units short and on hand
/// summed over the weeks, the shipments and kilograms by sea and otherwise, and their freight in yen, the per-kilogram
/// part and the base charges apart (shipments of unknown freight counted).
/// </summary>
public sealed record PolicyOutcome(
    string Group, ShipPolicy Policy, long Items, long Weeks, double Demand, double Served, double ShortUnitWeeks, double OnHandUnitWeeks, long SeaShipments,
    long FastShipments, double SeaKg, double FastKg, double FreightPerKg, double FreightBase, long UnknownFreight)
{
    public double FillRate => Demand > 0 ? Served / Demand : 1;
    public double SeaShare => SeaKg + FastKg > 0 ? SeaKg / (SeaKg + FastKg) : 0;
}

/// <summary>
/// Plays the weeks again with each <see cref="ShipPolicy"/>: what would have been ordered, by which route, and what the
/// stock would have been, against the demand that came.
/// </summary>
/// <remarks>
/// <para>
/// At each cut (a Sunday) the chain runs on the orders up to it (classification, forecast, safety stock), and each policy
/// orders as MRP does: if the stock and all on order, less the forecast over the planning lead time, falls below the safety
/// stock, it orders up to the safety stock and the forecast over the lead time and one week more, the MOQ at least. An
/// order arrives in the week its lead time ends (the 60th percentile, as planned) and serves that week's demand. The
/// demand is the orders' as they came, uncapped; what the stock cannot serve waits, as a back order.
/// </para>
/// <para>
/// Every item starts with its safety stock and the forecast over the sea's lead time, and nothing on order; the first
/// weeks (<c>warmup</c>) are played but not measured, nor are their orders. An order is counted if it arrives within the
/// weeks played. Lead times and freight are those of the tables as they are: the deliveries start in October 2024.
/// </para>
/// </remarks>
public static class RouteSimulation
{
    public const string All = "All", Forecast = "Forecast", OnDemand = "On demand";

    /// <summary>The items with a sea route and another, by <see cref="Routes.Candidates"/>.</summary>
    public static IQueryable<SimItem> Items(IQueryable<ItemPlace> places, RouteMasters masters, IQueryable<WarehouseOrdering> orderings)
    {
        IQueryable<RankedRoute> ranked = Routes.Ranked(Routes.Candidates(places, masters));
        var seas = ranked.Where(x => x.Sea && x.Best).Select(x => x.Route);
        var fasts = ranked.Where(x => !x.Sea && x.Best).Select(x => x.Route);

        return
            from s in seas
            join f in fasts on new { s.ITEMNUM, s.Warehouse } equals new { f.ITEMNUM, f.Warehouse }
            join o in orderings on new { s.ITEMNUM, s.Warehouse } equals new { o.ITEMNUM, o.Warehouse } into ordered
            from o in ordered.DefaultIfEmpty()
            orderby s.ITEMNUM, s.Warehouse
            select new SimItem(
                s.ITEMNUM, s.Warehouse, s.LeadDays, s.BaseCharge, s.CostPerKg, f.TransportMode, f.LeadDays, f.BaseCharge, f.CostPerKg, s.Weight,
                o == null || (o.MOQ ?? 0) < 1 ? 1 : o.MOQ!.Value, s.LeadDays);
    }

    /// <summary>
    /// Plays the weeks after <paramref name="firstCut"/> up to the last whole week of <paramref name="dataEnd"/> with each
    /// policy, for the items with demand in them and a route by sea and another.
    /// </summary>
    /// <param name="progress">Told each cut as it is planned.</param>
    public static List<PolicyOutcome> Run(
        BacktestData data, RouteMasters masters, IQueryable<WarehouseOrdering> orderings, DateOnly firstCut, DateOnly dataEnd, int warmup = 13,
        Action<DateOnly>? progress = null, bool scaleSafety = false, SafetyParams? safety = null, ForecastParams? forecastSettings = null)
    {
        if (firstCut.DayOfWeek != DayOfWeek.Sunday) throw new ArgumentException($"A cut ends a week: {firstCut} is a {firstCut.DayOfWeek}.", nameof(firstCut));
        DateOnly lastWeek = dataEnd.DayOfWeek == DayOfWeek.Sunday ? WeeklyDemand.MondayOf(dataEnd) : WeeklyDemand.MondayOf(dataEnd).AddDays(-7);
        DateOnly[] cuts = [.. Enumerable.Range(0, int.MaxValue).Select(k => firstCut.AddDays(7 * k)).TakeWhile(c => c.AddDays(1) <= lastWeek)];

        Dictionary<(string, string), double[]> demand = DemandByItem(data, firstCut.AddDays(1), lastWeek, cuts.Length);

        List<ItemPlace> places = [.. demand.Keys.Select(k => new ItemPlace(k.Item1, k.Item2))];
        List<SimItem> items = Items(places.AsPolarsQueryable(), masters, orderings).ToList();
        HashSet<(string, string)> simulated = [.. items.Select(i => (i.ITEMNUM, i.Warehouse))];

        // The plan of each item at each cut.
        Dictionary<(string, string), WeekPlan>[] plans = new Dictionary<(string, string), WeekPlan>[cuts.Length];
        for (int k = 0; k < cuts.Length; k++)
        {
            progress?.Invoke(cuts[k]);
            plans[k] = Plan(data, cuts[k], simulated, safety, forecastSettings);
        }

        // Items forecast at some cut, and those ordered only as customers order (never forecast).
        HashSet<(string, string)> forecast = [.. plans.SelectMany(p => p.Where(x => x.Value.Forecast.Any(f => f > 0)).Select(x => x.Key))];
        List<SimItem> planned = [.. items.Where(i => forecast.Contains((i.ITEMNUM, i.Warehouse)))], onDemand = [.. items.Where(i => !forecast.Contains((i.ITEMNUM, i.Warehouse)))];
        return
        [
            .. from g in new[] { (All, items), (Forecast, planned), (OnDemand, onDemand) }
               from policy in Enum.GetValues<ShipPolicy>()
               select Simulate(g.Item2, plans, demand, policy, warmup, g.Item1, scaleSafety),
        ];
    }

    internal static Dictionary<(string, string), WeekPlan> Plan(BacktestData data, DateOnly cut, HashSet<(string, string)> items, SafetyParams? settings = null,
        ForecastParams? forecastSettings = null)
    {
        using DataFrame classes = DemandClassification.Of(data.Lines, data.Replacements, data.Items, cut).ToDataFrame();
        IQueryable<DemandClass> classified = classes.AsQueryable<DemandClass>();
        IQueryable<DemandKind> kinds = classified.Select(c => new DemandKind(c.ITEMNUM, c.Warehouse, c.DemandType, c.ActivityLevel));
        using DataFrame forecast = DemandForecast.Weeks(data.Lines, data.Replacements, kinds, cut, forecastSettings).ToDataFrame();
        using DataFrame safety = SafetyStock.Of(data.Lines, data.Replacements, classified, data.Costs, data.WarehouseItemsAt(cut), cut, settings, forecastSettings).ToDataFrame();

        Dictionary<(string, string), double> safeties = [];
        foreach (ItemSafety s in safety.AsQueryable<ItemSafety>().ToList())
            if (items.Contains((s.ITEMNUM, s.Warehouse))) safeties[(s.ITEMNUM, s.Warehouse)] = s.FinalSafetyStock;

        return DemandForecast.ByItem(forecast.AsQueryable<ForecastWeek>())
            .Select(f => (Key: (f.Key.ITEMNUM, f.Key.Warehouse), Weeks: f))
            .Where(f => items.Contains(f.Key))
            .ToDictionary(f => f.Key, f => new WeekPlan([.. f.Weeks], safeties.GetValueOrDefault(f.Key)));
    }

    private sealed record WeekQuantity(int Week, double Quantity);

    /// <summary>
    /// Each item's demand in the <paramref name="weeks"/> weeks from <paramref name="firstWeek"/>, as it came: a replaced
    /// item's where it went in the end. Grouped by item in the engine (ToLookup), in arrays by week.
    /// </summary>
    internal static Dictionary<(string, string), double[]> DemandByItem(BacktestData data, DateOnly firstWeek, DateOnly lastWeek, int weeks)
    {
        using DataFrame weekly = WeeklyDemand.Of(data.Lines, data.Replacements, lastWeek.AddDays(6)).Where(w => w.Week >= firstWeek).ToDataFrame();
        int first = firstWeek.DayNumber;
        return weekly.AsQueryable<DemandWeek>()
            .ToLookup(w => new ItemPlace(w.ITEMNUM, w.Warehouse), w => new WeekQuantity((w.Week.DayNumber - first) / 7, w.Quantity))
            .ToDictionary(g => (g.Key.ITEMNUM, g.Key.Warehouse), g =>
            {
                double[] quantities = new double[weeks];
                foreach (WeekQuantity w in g) quantities[w.Week] = w.Quantity;
                return quantities;
            });
    }


    private sealed record Arrival(int Week, double Quantity);

    /// <summary>One policy over the weeks: <paramref name="plans"/> and <paramref name="demand"/> by week, from the first cut's.</summary>
    public static PolicyOutcome Simulate(
        IReadOnlyList<SimItem> items, IReadOnlyList<IReadOnlyDictionary<(string, string), WeekPlan>> plans, IReadOnlyDictionary<(string, string), double[]> demand,
        ShipPolicy policy, int warmup, string group = All, bool scaleSafety = false)
    {
        int weeks = plans.Count;
        double demanded = 0, served = 0, shortWeeks = 0, onHandWeeks = 0, seaKg = 0, fastKg = 0, perKg = 0, baseCharges = 0;
        long seaShipments = 0, fastShipments = 0, unknown = 0;

        foreach (SimItem item in items)
        {
            (string, string) key = (item.ITEMNUM, item.Warehouse);
            double[] wanted = demand.GetValueOrDefault(key) ?? new double[weeks];
            WeekPlan? first = plans[0].GetValueOrDefault(key);
            double stock = first is null ? 0 : first.Safety + Over(first.Forecast, 1, WeeksOf(item.SeaLead));
            List<Arrival> pipeline = [];

            for (int k = 0; k < weeks; k++)
            {
                if (plans[k].GetValueOrDefault(key) is WeekPlan plan)
                    foreach (var (arrival, quantity, bySea) in Orders(item, scaleSafety ? Scaled(item, plan, policy) : plan, stock, pipeline, policy, k))
                    {
                        pipeline.Add(new(arrival, quantity));
                        if (k < warmup || arrival >= weeks) continue;
                        (double? baseCharge, double? rate) = bySea ? (item.SeaBase, item.SeaPerKg) : (item.FastBase, item.FastPerKg);
                        double kg = (item.Weight ?? 0) * quantity;
                        if (bySea) { seaShipments++; seaKg += kg; } else { fastShipments++; fastKg += kg; }
                        if (rate is null || item.Weight is null) unknown++;
                        else { perKg += rate.Value * kg; baseCharges += baseCharge ?? 0; }
                    }

                stock += pipeline.Where(a => a.Week == k).Sum(a => a.Quantity);
                pipeline.RemoveAll(a => a.Week == k);
                double before = stock;
                stock -= wanted[k];
                if (k < warmup) continue;
                double wantedNow = Math.Max(wanted[k], 0);
                demanded += wantedNow;
                served += Math.Min(wantedNow, Math.Max(before, 0));
                shortWeeks += Math.Max(-stock, 0);
                onHandWeeks += Math.Max(stock, 0);
            }
        }

        return new(group, policy, items.Count, Math.Max(weeks - warmup, 0), demanded, served, shortWeeks, onHandWeeks, seaShipments, fastShipments, seaKg, fastKg, perKg,
            baseCharges, unknown);
    }

    /// <summary>
    /// The plan with the safety stock for the policy's planning lead time in place of the planned route's, as the square root of their
    /// weeks: the safety stock covers the deviation over the lead time.
    /// </summary>
    private static WeekPlan Scaled(SimItem item, WeekPlan plan, ShipPolicy policy) =>
        plan with { Safety = plan.Safety * Math.Sqrt((double)WeeksOf(policy == ShipPolicy.Fast ? item.FastLead : item.SeaLead) / WeeksOf(item.PlanLead)) };

    /// <summary>The weeks a lead time of <paramref name="days"/> from a cut takes: the week its order arrives is the last.</summary>
    internal static int WeeksOf(long days) => (int)Math.Max((days + 6) / 7, 1);

    /// <summary>The forecast of steps <paramref name="from"/> to <paramref name="to"/>, the last week again beyond the forecast, as MRP counts it.</summary>
    internal static double Over(double[] forecast, int from, int to)
    {
        double sum = 0;
        for (int s = from; s <= to; s++) sum += forecast.Length == 0 ? 0 : forecast[Math.Min(s, forecast.Length) - 1];
        return sum;
    }

    /// <summary>The orders a policy places at cut <paramref name="k"/>: the week each arrives, its quantity, and whether by sea.</summary>
    private static List<(int Week, double Quantity, bool BySea)> Orders(SimItem item, WeekPlan plan, double stock, List<Arrival> pipeline, ShipPolicy policy, int k)
    {
        List<(int, double, bool)> orders = [];
        bool bySea = policy != ShipPolicy.Fast;
        int lead = WeeksOf(bySea ? item.SeaLead : item.FastLead);
        double position = stock + pipeline.Sum(a => a.Quantity);
        double main = position - Over(plan.Forecast, 1, lead) < plan.Safety
            ? Math.Max(Math.Ceiling(plan.Safety + Over(plan.Forecast, 1, lead + 1) - position), item.Moq)
            : 0;
        if (policy != ShipPolicy.SeaFirst)
        {
            if (main > 0) orders.Add((k + lead - 1, main, bySea));
            return orders;
        }

        // What the stock falls short of the safety stock in the weeks the quick route can reach before the sea comes (an
        // order placed now by sea comes after them) flies, as part of the order; the rest goes by sea.
        int fast = WeeksOf(item.FastLead);
        double shortfall = 0;
        for (int s = fast; s < lead; s++)
        {
            double projected = stock + pipeline.Where(a => a.Week <= k + s - 1).Sum(a => a.Quantity) - Over(plan.Forecast, 1, s);
            shortfall = Math.Max(shortfall, plan.Safety - projected);
        }
        double bridge = shortfall > 0 ? Math.Max(Math.Ceiling(shortfall), item.Moq) : 0;
        if (main > 0) bridge = Math.Min(bridge, main);
        if (bridge > 0) orders.Add((k + fast - 1, bridge, false));
        if (main > bridge) orders.Add((k + lead - 1, main - bridge, true));
        return orders;
    }
}
