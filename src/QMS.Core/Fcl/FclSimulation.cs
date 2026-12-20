using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.LeadTime;
using QMS.Core.Route;

namespace QMS.Core.Fcl;

/// <summary>
/// A sea-only item at a warehouse, by its best sea route (the cheapest a piece, then the quicker): the vendor, whose lane
/// it ships on whatever the warehouse, the lead days, a piece's gross kilograms, litres and value, and the least it is
/// ordered in.
/// </summary>
/// <param name="RouteVendor">The vendor of its own best sea route: not <paramref name="VendorCode"/> where a hub has no route for it.</param>
/// <param name="Lots">The lot size it is ordered in multiples of, where MRP rounds to lots (IWI.WLOTS, 1 without).</param>
/// <param name="NeverFly">Whether it may never fly (<see cref="CargoRules"/>).</param>
/// <param name="FastLead">The lead days of its best route not by sea (the hub's first), 0 without one: what a bridge flies by.</param>
public sealed record FclItem(
    string ITEMNUM, string Warehouse, string VendorCode, long SeaLead, double GrossKg, double Litres, double Value, long Moq, string RouteVendor, long Lots = 1,
    bool NeverFly = false, long FastLead = 0);

/// <summary>A vendor's air freight: a base charge a shipment and yen a chargeable kilogram (the greater of the weight and 167 kg a m³).</summary>
public sealed record AirLane(double Base, double PerKg)
{
    /// <summary>The chargeable kilograms a cubic metre counts for by air.</summary>
    public const double KgPerM3 = 167;

    public double Cost(double kg, double litres) => Base + PerKg * Math.Max(kg, litres / 1000 * KgPerM3);
}

/// <summary>The items a simulation played and what each policy came to.</summary>
public sealed record FclRun(List<FclItem> Items, List<FclOutcome> Outcomes, SafetyFit? Fit = null);

/// <summary>
/// The safety stock consolidated items need, fitted on the early weeks measured and judged on the late: the forecast items'
/// fill as shipped today with the plans' safety stock (the service held), the least scale of it with which consolidation
/// reaches that on the early weeks, and each policy on the late weeks (today and pooled as planned, consolidated scaled).
/// </summary>
public sealed record SafetyFit(double TargetFill, double Scale, int EarlyWeeks, int LateWeeks, FclOutcome Today, FclOutcome Pooled, FclOutcome Consolidated);

/// <summary>How the sea orders of a lane are shipped.</summary>
public enum FclPolicy
{
    /// <summary>
    /// As shipped today: a vendor's week in a few shipments (the hub's two a week), its lines dealt out by weight, each
    /// shipment at its best charge and cleared on its own.
    /// </summary>
    Today,

    /// <summary>The week's lines of a vendor together: one LCL base a week, containers where they pay.</summary>
    Pooled,

    /// <summary>Pooled, and lines due in the coming weeks may come now to fill a container (<see cref="LotSizing"/>, rolling).</summary>
    Consolidated,
}

/// <summary>
/// What a policy came to over the weeks measured: demand and what the stock served, all and of the items forecast at some
/// cut (the rest are ordered only as customers order); PO lines, vendor-weeks shipped, containers
/// and kilograms; freight, customs and delivery in Japan (<see cref="Lane.Domestic"/>) and the cost of holding the stock on
/// hand (<see cref="Holding"/>), in yen; the value on hand at the end; the lot sizings the solver did not prove best in its
/// time; the container price as a multiple of the lanes'; the safety stock as a multiple of the plans'; and what the bridges flew:
/// shipments (a vendor's week together), kilograms and air freight (its customs and delivery in Domestic).
/// </summary>
public sealed record FclOutcome(
    FclPolicy Policy, long Items, long Weeks, double Demand, double Served, double ForecastDemand, double ForecastServed, long Lines, long Shipments, long Containers, double Kg, double Freight, double Domestic,
    double HoldingCost, double EndValue, long NotProven, double ContainerFactor = 1, double SafetyScale = 1, long AirShipments = 0, double AirKg = 0,
    double AirFreight = 0)
{
    public double FillRate => Demand > 0 ? Served / Demand : 1;

    /// <summary>The fill of the items forecast at some cut.</summary>
    public double ForecastFill => ForecastDemand > 0 ? ForecastServed / ForecastDemand : 1;

    /// <summary>The fill of the items never forecast, ordered only as customers order.</summary>
    public double OnDemandFill => Demand - ForecastDemand > 0 ? (Served - ForecastServed) / (Demand - ForecastDemand) : 1;
    /// <summary>Freight by sea and by air, customs and delivery, holding.</summary>
    public double Cost => Freight + AirFreight + Domestic + HoldingCost;
}

/// <summary>
/// Plays the weeks again for the consolidated items (<see cref="CargoRules"/>), all their orders by sea, with each <see cref="FclPolicy"/>.
/// </summary>
/// <remarks>
/// <para>
/// The items, plans and demand are <see cref="RouteSimulation"/>'s: at each cut the chain runs on the orders up to it and
/// MRP orders by the sea's lead time with MRP's own formula (<see cref="Consolidation.Project"/>, as <c>qms consolidate</c>
/// does): the forecast over the lead and the safety stock, less the stock and all on order. With air lanes, what falls short
/// before the sea comes flies first, as SmartMRP's bridge (goods that may never fly excepted), a vendor's week in one air
/// shipment; without, everything goes by sea. Warehouses share a port: a vendor's lines to either fill the
/// same containers.
/// </para>
/// <para>
/// <see cref="FclPolicy.Consolidated"/> (by <see cref="LotSizing.SolveByDue"/>, or line by line if <c>exact</c>) projects each item's MRP forward over the <c>horizon</c> on its forecast: the
/// orders it would place at the coming cuts, each due the week it would be placed. <see cref="LotSizing"/> chooses each
/// line's week; the lines of week 0 are ordered now (the projected ones with their projected quantity, so they arrive
/// early), the rest are planned again next week. The last cuts see only the weeks left.
/// </para>
/// <para>
/// Freight counts the orders placed in the weeks measured (after the warm-up, or a window of them), wherever they arrive;
/// holding the stock on hand each week measured.
/// In the warm-up every policy orders as MRP does, so that none starts the weeks measured with stock brought early.
/// </para>
/// </remarks>
public static class FclSimulation
{
    /// <summary>
    /// The sea-only items of <paramref name="places"/> with a sea route. With a <paramref name="hub"/>, every item ships on
    /// the hub's lane: by the hub's sea route where it has one, else in the hub's median lead time to the warehouse.
    /// </summary>
    public static IQueryable<FclItem> Items(
        IQueryable<ItemPlace> places, RouteMasters masters, IQueryable<ItemGoods> goods, IQueryable<WarehouseOrdering> orderings, CargoRules rules,
        string? hub = null)
    {
        string first = hub ?? "";
        // Each item's best sea route, the hub's first.
        IQueryable<RankedRoute> all = Routes.Ranked(Routes.Candidates(places, masters), hub);
        IQueryable<RankedRoute> ranked = all.Where(r => r.Sea);
        IQueryable<RouteCandidate> fasts = all.Where(r => !r.Sea && r.Best).Select(r => r.Route);

        // An item the hub has no route for comes by the hub's usual lead time to its warehouse: its items' median.
        var hubLeads =
            from r in ranked
            where r.Best && r.Route.VendorCode == first
            group (double)r.Route.LeadDays by r.Route.Warehouse into g
            select new { Warehouse = g.Key, Days = g.Quantile(0.5, QuantileMethod.Linear) };

        return
            from r in ranked
            where r.Best
            join h in hubLeads on r.Route.Warehouse equals h.Warehouse into led
            from h in led.DefaultIfEmpty()
            join g in Cargo.Of(goods, rules) on r.Route.ITEMNUM equals g.ITEMNUM
            where g.Consolidated
            join f in fasts on new { r.Route.ITEMNUM, r.Route.Warehouse } equals new { f.ITEMNUM, f.Warehouse } into flown
            from f in flown.DefaultIfEmpty()
            join o in orderings on new { r.Route.ITEMNUM, r.Route.Warehouse } equals new { o.ITEMNUM, o.Warehouse } into ordered
            from o in ordered.DefaultIfEmpty()
            orderby r.Route.ITEMNUM, r.Route.Warehouse
            select new FclItem(
                r.Route.ITEMNUM, r.Route.Warehouse, hub ?? r.Route.VendorCode,
                hub == null || r.Route.VendorCode == first || h == null || h.Days == null ? r.Route.LeadDays : (long)Math.Ceiling(h.Days!.Value), g.GrossKg, g.Litres, g.Cost, o == null || (o.MOQ ?? 0) < 1 ? 1 : o.MOQ!.Value,
                r.Route.VendorCode, o == null || (o.WLOTS ?? 0) < 1 ? 1 : o.WLOTS!.Value, g.SeaOnly, f == null ? 0 : f.LeadDays);
    }

    /// <summary>
    /// Each vendor's sea lane, from <paramref name="portFits"/>: <see cref="FreightCharges.Of"/> fitted with every
    /// warehouse taken as one port (<see cref="Port"/>), as the containers are. LCL as fitted, a container at what
    /// <paramref name="containerAtKg"/> cost by LCL; a vendor under two global codes takes the fit of more shipments.
    /// </summary>
    public static Dictionary<string, Lane> Lanes(IQueryable<FreightFit> portFits, double containerAtKg = 7_500) =>
        (from f in portFits
         where f.TransportMode == TransportModes.Vessel && f.VendorCode != null
         orderby f.SampleCount descending
         select new { VendorCode = f.VendorCode!, f.BaseCharge, f.CostPerKg })
        .ToList()
        .DistinctBy(f => f.VendorCode)
        .ToDictionary(f => f.VendorCode, f => new Lane(f.BaseCharge, f.CostPerKg * 1000, f.BaseCharge + f.CostPerKg * containerAtKg));

    /// <summary>Each vendor's air lane, from <paramref name="portFits"/> as <see cref="Lanes"/>: the fit of more shipments.</summary>
    public static Dictionary<string, AirLane> AirLanes(IQueryable<FreightFit> portFits) =>
        (from f in portFits
         where f.TransportMode == TransportModes.Air && f.VendorCode != null
         orderby f.SampleCount descending
         select new { VendorCode = f.VendorCode!, f.BaseCharge, f.CostPerKg })
        .ToList()
        .DistinctBy(f => f.VendorCode)
        .ToDictionary(f => f.VendorCode, f => new AirLane(f.BaseCharge, f.CostPerKg));

    /// <summary>
    /// The vendor code of a <paramref name="hub"/> given as a vendor code or as its group's global code (such as the one
    /// people remember it by), which must name one vendor with a sea lane in <paramref name="lanes"/>.
    /// </summary>
    public static string ResolveHub(string hub, IQueryable<VendorGlobalCode> codes, IReadOnlyDictionary<string, Lane> lanes)
    {
        List<VendorGlobalCode> known = codes.ToList();
        string[] matches = known.Any(c => c.VendorCode == hub) ? [hub] : [.. known.Where(c => c.GlobalCode == hub).Select(c => c.VendorCode).Distinct()];
        string vendor = matches.Length switch
        {
            1 => matches[0],
            0 => throw new ArgumentException($"The hub {hub} is neither a vendor code nor a global code in VENDOR_MASTER."),
            _ => throw new ArgumentException($"The global code {hub} names vendors {string.Join(", ", matches)}: give the vendor code."),
        };
        return lanes.ContainsKey(vendor)
            ? vendor
            : throw new ArgumentException($"The hub {hub} (vendor {vendor}) has no sea charges fitted: no lane to consolidate on.");
    }

    /// <summary>The one warehouse the lanes are fitted for: the warehouses share a port.</summary>
    public const string Port = "port";

    /// <summary>Plans the cuts (see <see cref="RouteSimulation.Run"/>) and plays each policy on them, at each container price.</summary>
    public static FclRun Run(
        BacktestData data, RouteMasters masters, IQueryable<ItemGoods> goods, CargoRules rules, IQueryable<WarehouseOrdering> orderings, IReadOnlyDictionary<string, Lane> lanes,
        DateOnly firstCut, DateOnly dataEnd, Holding holding, int warmup = 13, int horizon = 8, Action<DateOnly>? progress = null,
        IReadOnlyList<double>? containerFactors = null, string? hub = null, double? targetFill = null, bool exact = false, bool fitSafety = false,
        SafetyParams? safety = null, ForecastParams? forecast = null, MrpParams? mrp = null, IReadOnlyDictionary<string, AirLane>? air = null)
    {
        if (firstCut.DayOfWeek != DayOfWeek.Sunday) throw new ArgumentException($"A cut ends a week: {firstCut} is a {firstCut.DayOfWeek}.", nameof(firstCut));
        DateOnly lastWeek = dataEnd.DayOfWeek == DayOfWeek.Sunday ? WeeklyDemand.MondayOf(dataEnd) : WeeklyDemand.MondayOf(dataEnd).AddDays(-7);
        DateOnly[] cuts = [.. Enumerable.Range(0, int.MaxValue).Select(k => firstCut.AddDays(7 * k)).TakeWhile(c => c.AddDays(1) <= lastWeek)];

        Dictionary<(string, string), double[]> demand = RouteSimulation.DemandByItem(data, firstCut.AddDays(1), lastWeek, cuts.Length);

        List<ItemPlace> places = [.. demand.Keys.Select(k => new ItemPlace(k.Item1, k.Item2))];
        List<FclItem> items = [.. Items(places.AsPolarsQueryable(), masters, goods, orderings, rules, hub).ToList().Where(i => lanes.ContainsKey(i.VendorCode))];
        HashSet<(string, string)> simulated = [.. items.Select(i => (i.ITEMNUM, i.Warehouse))];

        var plans = new Dictionary<(string, string), WeekPlan>[cuts.Length];
        for (int k = 0; k < cuts.Length; k++)
        {
            progress?.Invoke(cuts[k]);
            plans[k] = RouteSimulation.Plan(data, cuts[k], simulated, safety, forecast);
        }

        List<FclOutcome> outcomes = [];
        foreach (double factor in containerFactors ?? [1.0])
        {
            Dictionary<string, Lane> priced = lanes.ToDictionary(l => l.Key, l => l.Value with { ContainerPrice = l.Value.ContainerPrice * factor });
            foreach (FclPolicy policy in Enum.GetValues<FclPolicy>())
            {
                FclOutcome Play(double scale) =>
                    Simulate(items, plans, demand, priced, holding, policy, warmup, horizon, scale, exact: exact, mrp: mrp, air: air, maxAirKg: rules.MaxAirKg) with { ContainerFactor = factor };
                outcomes.Add(targetFill is double fill ? AtFill(Play, fill) : Play(1));
            }
        }
        SafetyFit? fit = null;
        if (fitSafety)
        {
            double factor = (containerFactors ?? [1.0])[0];
            Dictionary<string, Lane> priced = lanes.ToDictionary(l => l.Key, l => l.Value with { ContainerPrice = l.Value.ContainerPrice * factor });
            int middle = warmup + (cuts.Length - warmup) / 2;
            FclOutcome Play(FclPolicy policy, double scale, int from, int to) =>
                Simulate(items, plans, demand, priced, holding, policy, warmup, horizon, scale, exact: exact, measureFrom: from, measureTo: to, mrp: mrp, air: air, maxAirKg: rules.MaxAirKg)
                with { ContainerFactor = factor };
            double target = Play(FclPolicy.Today, 1, warmup, middle).ForecastFill;
            double scale = AtFill(s => Play(FclPolicy.Consolidated, s, warmup, middle), target).SafetyScale;
            fit = new(target, scale, middle - warmup, cuts.Length - middle,
                Play(FclPolicy.Today, 1, middle, cuts.Length), Play(FclPolicy.Pooled, 1, middle, cuts.Length), Play(FclPolicy.Consolidated, scale, middle, cuts.Length));
        }
        return new(items, outcomes, fit);
    }

    /// <summary>
    /// The outcome with the least safety-stock scale whose forecast items reach <paramref name="fill"/>, by bisection between
    /// 0 and 16 times the plans' (the fill rises with the stock, not quite steadily: within about 1 %). Items never forecast
    /// hold no stock whatever the scale: MRP orders them only on a back order.
    /// </summary>
    private static FclOutcome AtFill(Func<double, FclOutcome> play, double fill, int steps = 12)
    {
        double low = 0, high = 16;
        FclOutcome best = play(high);
        for (int i = 0; i < steps; i++)
        {
            double middle = (low + high) / 2;
            FclOutcome o = play(middle);
            if (o.ForecastFill >= fill) { best = o; high = middle; } else low = middle;
        }
        return best;
    }

    private sealed record Arrival(int Week, double Quantity);

    private sealed class State(FclItem item, double stock)
    {
        public FclItem Item { get; } = item;
        public double Stock { get; set; } = stock;
        public List<Arrival> Pipeline { get; } = [];
        public double Position => Stock + Pipeline.Sum(a => a.Quantity);
    }

    /// <summary>One policy over the weeks, every item's orders by sea.</summary>
    public static FclOutcome Simulate(
        IReadOnlyList<FclItem> items, IReadOnlyList<IReadOnlyDictionary<(string, string), WeekPlan>> plans, IReadOnlyDictionary<(string, string), double[]> demand,
        IReadOnlyDictionary<string, Lane> lanes, Holding holding, FclPolicy policy, int warmup, int horizon = 8, double safetyScale = 1,
        int todayShipments = 2, bool exact = false, int? measureFrom = null, int? measureTo = null, MrpParams? mrp = null,
        IReadOnlyDictionary<string, AirLane>? air = null, double? maxAirKg = null)
    {
        MrpParams rules = mrp ?? new();
        int from = Math.Max(measureFrom ?? warmup, warmup), to = Math.Min(measureTo ?? plans.Count, plans.Count);
        HashSet<(string, string)> forecast = [.. plans.SelectMany(p => p.Where(x => x.Value.Forecast.Any(f => f > 0)).Select(x => x.Key))];
        int weeks = plans.Count;
        WeekPlan? PlanOf(int k, FclItem item) =>
            plans[k].GetValueOrDefault((item.ITEMNUM, item.Warehouse)) is WeekPlan p ? new(p.Forecast, p.Safety * safetyScale) : null;
        List<State> states = [];
        foreach (FclItem item in items)
        {
            WeekPlan? first = PlanOf(0, item);
            int lead = RouteSimulation.WeeksOf(item.SeaLead);
            states.Add(new(item, first is null ? 0 : first.Safety + RouteSimulation.Over(first.Forecast, 1, lead)));
        }

        double demanded = 0, served = 0, forecastDemanded = 0, forecastServed = 0, kg = 0, freight = 0, domestic = 0, holdingCost = 0;
        double airKg = 0, airFreight = 0;
        long lines = 0, shipments = 0, containers = 0, notProven = 0, airShipments = 0;
        for (int k = 0; k < weeks; k++)
        {
            // The lines each vendor ships this week; in the warm-up, as ordered, so that no policy starts with stock brought early.
            bool consolidate = policy == FclPolicy.Consolidated && k >= warmup;
            foreach (var lane in states.GroupBy(s => s.Item.VendorCode))
            {
                List<(State State, double Quantity, int Due)> candidates = [];
                List<(State State, long Quantity)> bridges = [];
                AirLane? flight = air?.GetValueOrDefault(lane.Key);
                foreach (State s in lane)
                {
                    if (PlanOf(k, s.Item) is not WeekPlan plan) continue;
                    int reach = consolidate ? Math.Min(horizon, weeks - k) : 1;
                    // What falls short before the sea comes flies, as SmartMRP's bridge, as part of this week's order.
                    (long bridge, long order) = flight == null ? (0, 0) : Bridge(s, plan, k, rules, maxAirKg);
                    if (bridge > 0)
                    {
                        bridges.Add((s, bridge));
                        s.Pipeline.Add(new(k + RouteSimulation.WeeksOf(s.Item.FastLead) - 1, bridge));
                    }
                    foreach (var (due, quantity) in Consolidation.Project(
                                 s.Position - bridge, plan.Safety, plan.Forecast, RouteSimulation.WeeksOf(s.Item.SeaLead), s.Item.Moq, reach,
                                 bridge > 0 ? Math.Max(order, bridge) : null, bridge, s.Item.Lots, mrp))
                        candidates.Add((s, quantity, due));
                }

                if (flight != null && bridges.Count > 0 && k >= from && k < to)
                {
                    double flownKg = bridges.Sum(b => b.Quantity * b.State.Item.GrossKg), flownLitres = bridges.Sum(b => b.Quantity * b.State.Item.Litres);
                    airShipments++;
                    airKg += flownKg;
                    airFreight += flight.Cost(flownKg, flownLitres);
                    domestic += lanes[lane.Key].Domestic;
                }
                if (candidates.Count == 0) continue;

                List<(State State, double Quantity)> now;
                Lane rates = lanes[lane.Key];
                if (consolidate && candidates.Any(c => c.Due > 0))
                {
                    List<CargoLine> cargo = [.. candidates.Select((c, i) => new CargoLine(
                        $"{i}", c.Quantity * c.State.Item.GrossKg, c.Quantity * c.State.Item.Litres, c.Quantity * c.State.Item.Value, c.Due))];
                    LotPlan lot = exact
                        ? LotSizing.Solve(cargo, Math.Min(horizon, weeks - k), rates, holding, seconds: 5)
                        : LotSizing.SolveByDue(cargo, Math.Min(horizon, weeks - k), rates, holding, seconds: 5);
                    now = [.. candidates.Where((c, i) => lot.LineWeeks[i] == 0).Select(c => (c.State, c.Quantity))];
                    if (!lot.Optimal) notProven++;
                }
                else now = [.. candidates.Where(c => c.Due == 0).Select(c => (c.State, c.Quantity))];

                foreach (var (s, quantity) in now) s.Pipeline.Add(new(k + RouteSimulation.WeeksOf(s.Item.SeaLead) - 1, quantity));
                if (k < from || k >= to || now.Count == 0) continue;

                lines += now.Count;
                long Kg((State State, double Quantity) l) => (long)Math.Round(l.Quantity * l.State.Item.GrossKg);
                long Litres((State State, double Quantity) l) => (long)Math.Round(l.Quantity * l.State.Item.Litres);
                kg += now.Sum(Kg);
                // Today's shipments: the heaviest line first into the lightest shipment.
                int count = policy == FclPolicy.Today ? Math.Min(todayShipments, now.Count) : 1;
                long[] shippedKg = new long[count], shippedLitres = new long[count];
                foreach (var l in now.OrderByDescending(Kg))
                {
                    int lightest = Array.IndexOf(shippedKg, shippedKg.Min());
                    shippedKg[lightest] += Kg(l);
                    shippedLitres[lightest] += Litres(l);
                }
                for (int i = 0; i < count; i++)
                {
                    freight += LotSizing.WeekCost(rates, shippedKg[i], shippedLitres[i]) / 100.0 - rates.Domestic;
                    domestic += rates.Domestic;
                    shipments++;
                    containers += LotSizing.Split(rates, shippedKg[i], shippedLitres[i]).Containers;
                }
            }

            foreach (State s in states)
            {
                s.Stock += s.Pipeline.Where(a => a.Week == k).Sum(a => a.Quantity);
                s.Pipeline.RemoveAll(a => a.Week == k);
                double before = s.Stock;
                double wanted = demand.GetValueOrDefault((s.Item.ITEMNUM, s.Item.Warehouse))?[k] ?? 0;
                s.Stock -= wanted;
                if (k < from || k >= to) continue;
                double met = Math.Min(Math.Max(wanted, 0), Math.Max(before, 0));
                demanded += Math.Max(wanted, 0);
                served += met;
                if (forecast.Contains((s.Item.ITEMNUM, s.Item.Warehouse))) { forecastDemanded += Math.Max(wanted, 0); forecastServed += met; }
                double onHand = Math.Max(s.Stock, 0);
                holdingCost += holding.PerWeek(onHand * s.Item.Litres, onHand * s.Item.Value);
            }
        }

        return new(policy, items.Count, Math.Max(to - from, 0), demanded, served, forecastDemanded, forecastServed, lines, shipments, containers, kg, freight, domestic, holdingCost,
            states.Sum(s => Math.Max(s.Stock, 0) * s.Item.Value), notProven, SafetyScale: safetyScale, AirShipments: airShipments, AirKg: airKg,
            AirFreight: airFreight);
    }

    /// <summary>
    /// SmartMRP's bridge for an item this week: the most its stock, with what is on its way, falls short of the safety stock
    /// (its <see cref="MrpParams.BridgeTo"/> share) in the weeks its quick route reaches before the sea does, rounded up, the MOQ at least, no more than this week's
    /// order (if there is one), and with that order's last piece where the rest is only its rounding up; and that order.
    /// None for goods that may never fly, without a quick route, or where the bridge would weigh more than
    /// <paramref name="maxAirKg"/>: then it all goes by sea.
    /// </summary>
    private static (long Bridge, long Order) Bridge(State s, WeekPlan plan, int k, MrpParams mrp, double? maxAirKg)
    {
        FclItem item = s.Item;
        int fast = RouteSimulation.WeeksOf(item.FastLead), sea = RouteSimulation.WeeksOf(item.SeaLead);
        if (item.NeverFly || item.FastLead <= 0 || fast >= sea) return (0, 0);

        double shortfall = 0;
        for (int w = fast; w < sea; w++)
        {
            double projected = s.Stock + s.Pipeline.Where(a => a.Week <= k + w - 1).Sum(a => a.Quantity) - RouteSimulation.Over(plan.Forecast, 1, w);
            shortfall = Math.Max(shortfall, plan.Safety * mrp.BridgeTo - projected);
        }
        if (shortfall <= Mrp.PieceDust) return (0, 0);

        double net = RouteSimulation.Over(plan.Forecast, 1, sea) + plan.Safety - s.Position;
        long order = Mrp.Quantity(net, item.Moq, item.Lots, mrp);
        long least = mrp.UseMoq ? Math.Max(Math.Max(item.Moq, mrp.MinMoq), 1) : 1;
        long bridge = Math.Max((long)Math.Ceiling(shortfall - Mrp.PieceDust), least);
        if (order > 0) bridge = Math.Min(bridge, order);
        if (order - bridge == 1 && net - bridge < 1 - Mrp.PieceDust) bridge = order;
        return bridge * item.GrossKg > maxAirKg ? (0, 0) : (bridge, order);
    }
}
