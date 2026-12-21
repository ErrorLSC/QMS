using System.Text.Json;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Runs;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Core.Decisions;

/// <summary>An item found by a part of its number or description.</summary>
public sealed record ItemFound(string ITEMNUM, string? IDESC);

/// <summary>An item as the item master has it, and what a piece is taken to weigh and take up, packed.</summary>
/// <param name="WeightSource">Where its weight is from (<see cref="Cargo.FromMaster"/>, <see cref="Cargo.FromGroup"/>, <see cref="Cargo.Unknown"/>).</param>
public sealed record ItemFacts(string? IDESC, string? CXPPLC, string? PGC, double? ISCST, double? NETWEIGHT_KG, string? IVEND, string? VNDNAM, double GrossKg, double Litres, string WeightSource);

/// <summary>An item at a warehouse as the ERP has it: its settings and its stock. Null where it has none.</summary>
public sealed record PlaceFacts(long? WLEAD, long? WSAFE, long? MOQ, long? WLOTS, double? QTYOH, double? AVAIL, double? IONOD);

/// <summary>A month's customer demand of an item at a warehouse, by the day ordered.</summary>
public sealed record ItemMonth(DateOnly Month, long Lines, double Pieces);

/// <summary>An item's demand: its classification, its months to the plan's day, and what was on order then, wanted later.</summary>
public sealed record DemandFacts(string DemandType, string ActivityLevel, long WeeksWithDemand, double ZeroRatio, double? CV, IReadOnlyList<ItemMonth> Months, long KnownLines, double KnownPieces);

/// <summary>An item's forecast by week, and whose it is where planners changed it.</summary>
public sealed record ForecastFacts(string Model, double Monthly, IReadOnlyList<double> Weeks, string? AdjustedWhy);

/// <summary>An item's safety stock: the service level aimed at, what the formula gives, and what the plan takes (the ERP's where that is more).</summary>
/// <summary>An item's safety stock: computed, the floor under it (a planner's, or the ERP's WSAFE no planner has kept), and which is used.</summary>
public sealed record SafetyFacts(double? ServiceLevel, double Calculated, double Taken, double? Floor = null, string? FloorSource = null, string? Source = null);

/// <summary>
/// What the demand over the lead time is made of (DEMAND_NETTING): the forecast, the part of it the known orders consumed, and
/// what is needed besides: known orders no stock is allocated to, what other warehouses are to be sent, a new product's first stock.
/// </summary>
public sealed record DemandSplit(double Forecast, double Consumed, double Besides);

/// <summary>
/// How the quantity of an item was come by: the demand over the lead time it is planned by and the safety stock, less what
/// is available and on order; then what was ordered, by which routes.
/// </summary>
/// <param name="Demand">
/// What MRP plans for (Forecast_within_LT): the forecast the known orders left, and the orders the stock's allocation does not
/// hold. Those it holds are off the available stock already, and not counted twice.
/// </param>
/// <param name="Split">What the demand is made of; null where the lead time is not told or runs past the weeks forecast.</param>
/// <param name="LeadDays">The lead time it is planned by; null where the lines do not tell (a flight alone).</param>
/// <param name="Net">What is needed; below 0: more than enough.</param>
public sealed record OrderDerivation(
    long? LeadDays, double Demand, double SafetyStock, long Available, long OnOrder, double Net, long MOQ, long Quantity, string? Reason, DateOnly? NeedDate, IReadOnlyList<SmartOrder> Lines, DemandSplit? Split = null)
{
    /// <summary>Why the quantity is not the need itself.</summary>
    public string? Rounding =>
        Net <= 0 ? null // nothing is needed over the whole lead time: the lines say why they are there
        : Math.Abs(Quantity - Net) < Mrp.PieceDust ? null
        : Quantity == MOQ && MOQ > Net ? MinimumOrder
        : Quantity == (long)Math.Ceiling(Net - Mrp.PieceDust) ? WholePieces
        : Adjusted;

    public const string MinimumOrder = "MinimumOrder", WholePieces = "WholePieces", Adjusted = "Adjusted";

    /// <summary>The weeks the lead time counts as, those begun whole.</summary>
    public int? LeadWeeks => LeadDays is long days ? (int)Math.Max((days + 6) / 7, 1) : null;

    /// <summary>With what the demand is made of, by the item's weeks of DEMAND_NETTING.</summary>
    public OrderDerivation SplitBy(IReadOnlyList<NettedWeek> weeks)
    {
        // Past the weeks forecast MRP counts the last again; those are not told apart.
        if (LeadWeeks is not int lead || lead > weeks.Select(w => w.Step).DefaultIfEmpty(0).Max() && weeks.Count > 0) return this;
        NettedWeek[] within = [.. weeks.Where(w => w.Step >= 1 && w.Step <= lead)];
        double forecast = within.Sum(w => w.Forecast), left = within.Sum(w => w.NetForecast);
        return this with { Split = new(forecast, forecast - left, Demand - left) };
    }

    /// <summary>The derivation of an item's lines of one plan; null where it has none.</summary>
    public static OrderDerivation? Of(IReadOnlyList<SmartOrder> lines)
    {
        if (lines.Count == 0) return null;
        SmartOrder any = lines[0];
        return new(lines.FirstOrDefault(l => l.Plan != SmartMrp.Bridge)?.LeadDays, any.Forecast_within_LT, any.SafetyStock, any.AvailableStock, any.OnOrder, any.NetRequirement, any.MOQ, lines.Sum(l => l.OrderQty),
            any.OrderReason, lines.Min(l => l.NeedDate), lines);
    }
}

/// <summary>Everything the plan of <paramref name="Day"/> knew of an item at a warehouse, and what it made of it.</summary>
/// <param name="Warehouses">Those that keep the item.</param>
/// <param name="Excluded">Why it is left out of planning now; null where it is not.</param>
/// <param name="Replaces">The items whose demand and stock count as its.</param>
public sealed record ItemBook(
    DateOnly Day, string ITEMNUM, string Warehouse, IReadOnlyList<string> Warehouses, ItemFacts Item, PlaceFacts Place, DemandFacts? Demand, ForecastFacts? Forecast, SafetyFacts? Safety,
    OrderDerivation? Order, IReadOnlyList<ManualRoute> Routes, string? FromWarehouse, string? RoutesRefusal, IReadOnlyList<string> Replaces, IReadOnlyList<string> ReplacedBy, string? Excluded);

/// <summary>An item's data and the derivation of its order, in the published plan: for everyone to read.</summary>
public sealed class ItemDesk(PlanLake lake, RunSettings settings)
{
    public const int MonthsShown = 13;

    private sealed record Master(string ITEMNUM, string? IDESC, string? CXPPLC, string? PGC, double? ISCST, double? NETWEIGHT_KG, string? IVEND, string? VNDNAM);

    private sealed record Held(string ITEMNUM, string Warehouse, double? QTYOH, double? AVAIL, double? IONOD);

    /// <summary>The items whose number or description has the text, those whose number begins with it first.</summary>
    public List<ItemFound> Search(string text, int most = 20)
    {
        text = text.Trim().ToUpperInvariant();
        if (text.Length < 2 || !lake.Has("IIM")) return [];
        using DataFrame items = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "IDESC");
        return Found(items.AsQueryable<ItemFound>(), text).Take(most).ToList();
    }

    public static IQueryable<ItemFound> Found(IQueryable<ItemFound> items, string text) =>
        from i in items
        where i.ITEMNUM.ToUpper().Contains(text) || (i.IDESC ?? "").ToUpper().Contains(text)
        orderby i.ITEMNUM.ToUpper().StartsWith(text) descending, i.ITEMNUM
        select i;

    /// <summary>The lines of the day's published plan for an item at a warehouse, and how they were come by; null where there are none.</summary>
    public OrderDerivation? Derivation(DateOnly day, string item, string warehouse)
    {
        using DataFrame? orders = lake.Published(MrpTable.Name, day);
        if (orders == null || OrderDerivation.Of(orders.AsQueryable<SmartOrder>().Where(o => o.ITEMNUM == item && o.Warehouse == warehouse).OrderByDescending(o => o.LeadDays).ToList()) is not OrderDerivation found) return null;
        using DataFrame? netted = lake.Published(Netting.Name, day);
        return netted == null ? found : found.SplitBy(netted.AsQueryable<NettedWeek>().Where(w => w.ITEMNUM == item && w.Warehouse == warehouse).ToList());
    }

    /// <summary>The safety stock of an item at a warehouse in the day's published plan, and whether it is the minimum; null where it has none.</summary>
    public SafetyFacts? Safety(DateOnly day, string item, string warehouse)
    {
        using DataFrame? safeties = lake.Published(SafetyTable.Name, day);
        ItemSafety? s = safeties?.AsQueryable<ItemSafety>().Where(s => s.ITEMNUM == item && s.Warehouse == warehouse).ToList().FirstOrDefault();
        return s == null ? null : new(s.RecommendedServiceLevel, s.DynamicSafetyStock, s.FinalSafetyStock, s.FloorSafetyStock, s.FloorSource, s.SafetySource);
    }

    /// <summary>An item at a warehouse (null: the first that keeps it) in the newest published plan; null where there is no plan or no such item.</summary>
    public ItemBook? Open(string item, string? warehouse = null)
    {
        if (ScenarioLake.BaseDay(lake) is not DateOnly day) return null;
        ProductionOverrides production = new(settings.Overrides);
        // A branch no table has: what is published is read, whatever waits in the draft.
        LakeStore published = new(lake, new LakeWarehouse(lake), day, "published-only") { Standing = production.ValidOn(day), Manual = production.PrioritiesOn(day), Planners = new Route.RoutePriorities(settings.Overrides).All() };
        using Sources source = new(published);
        if (source.Table("IIM", "ITEMNUM", "IDESC", "CXPPLC", "PGC", "ISCST", "NETWEIGHT_KG", "IVEND", "VNDNAM").AsQueryable<Master>().Where(i => i.ITEMNUM == item).ToList().FirstOrDefault() is not Master master) return null;
        List<WarehouseOrdering> kept = source.Orderings().Where(o => o.ITEMNUM == item).OrderBy(o => o.Warehouse).ToList();
        string at = warehouse ?? kept.FirstOrDefault()?.Warehouse ?? source.Orderings().Select(o => o.Warehouse).Distinct().ToList().Order(StringComparer.Ordinal).FirstOrDefault() ?? "";
        WarehouseOrdering? rules = kept.FirstOrDefault(k => k.Warehouse == at);
        Held? held = source.Table("STKOH_IWI_AVAIL", "ITEMNUM", "Warehouse", "QTYOH", "AVAIL", "IONOD").AsQueryable<Held>().Where(s => s.ITEMNUM == item && s.Warehouse == at).ToList().FirstOrDefault();

        ItemQuote? quote = null;
        string? refusal = null;
        CargoRules cargo = CargoRules.None;
        try
        {
            cargo = settings.Config().CargoRules;
            quote = ManualOrders.Quote(published, day, item, at, cargo);
        }
        catch (Exception e) when (e is InvalidOperationException or InvalidDataException) { refusal = e.Message; }
        ItemCargo weighed = quote?.Cargo ?? Cargo.Of(source.Goods(), cargo).Where(c => c.ITEMNUM == item).ToList()[0];

        DemandClass? kind = source.Table(DemandTypeTable.Name).AsQueryable<DemandClass>().Where(c => c.ITEMNUM == item && c.Warehouse == at).ToList().FirstOrDefault();
        ItemForecast? forecast = source.Table(ForecastTable.Name).AsQueryable<ItemForecast>().Where(f => f.ITEMNUM == item && f.Warehouse == at).ToList().FirstOrDefault();
        ItemSafety? safety = source.Table(SafetyTable.Name).AsQueryable<ItemSafety>().Where(s => s.ITEMNUM == item && s.Warehouse == at).ToList().FirstOrDefault();
        List<OrderLine> asked = source.CustomerOrders().Where(o => o.ITEMNUM == item && o.Warehouse == at && o.Ordered <= day).ToList();
        DateOnly month = new(day.Year, day.Month, 1);
        ILookup<DateOnly, OrderLine> placed = asked.ToLookup(o => new DateOnly(o.Ordered.Year, o.Ordered.Month, 1));
        List<OrderLine> known = [.. asked.Where(o => o.Requested > day)];
        // Every month, those without an order too: a gap is what makes demand intermittent.
        ItemMonth[] months = [.. Enumerable.Range(0, MonthsShown).Select(i => month.AddMonths(-i)).Select(m => new ItemMonth(m, placed[m].LongCount(), placed[m].Sum(o => o.LQORD)))];

        List<Replacement> replaced = source.Replacements().Where(r => r.ITEMNUM_PARENT == item || r.ITEMNUM_CHILD == item).ToList();
        InactiveItem? excluded = new InactiveItems(settings.Overrides).Now().FirstOrDefault(i => i.ITEMNUM == item && (i.Warehouse == null || i.Warehouse == at));
        return new(
            day, item, at, [.. kept.Select(k => k.Warehouse)],
            new(master.IDESC?.Trim(), master.CXPPLC, master.PGC, master.ISCST, master.NETWEIGHT_KG, master.IVEND?.Trim(), master.VNDNAM?.Trim(), weighed.GrossKg, weighed.Litres, weighed.WeightSource),
            new(rules?.WLEAD, rules?.WSAFE, rules?.MOQ, rules?.WLOTS, held?.QTYOH, held?.AVAIL, held?.IONOD),
            kind == null ? null : new(kind.DemandType, kind.ActivityLevel, kind.WeeksWithDemand, kind.ZeroRatio, kind.CV is double cv && double.IsFinite(cv) ? cv : null, months, known.Count, known.Sum(o => o.LQORD)),
            forecast == null ? null : new(forecast.ForecastModel, forecast.Forecast_monthly, JsonSerializer.Deserialize<double[]>(forecast.ForecastSeriesJSON) ?? [], forecast.AdjustedWhy),
            safety == null ? null : new(safety.RecommendedServiceLevel, safety.DynamicSafetyStock, safety.FinalSafetyStock, safety.FloorSafetyStock, safety.FloorSource, safety.SafetySource),
            Derivation(day, item, at), quote?.Routes ?? [], quote?.FromWarehouse, refusal,
            [.. replaced.Where(r => r.ITEMNUM_CHILD == item).Select(r => r.ITEMNUM_PARENT).Distinct()], [.. replaced.Where(r => r.ITEMNUM_PARENT == item).Select(r => r.ITEMNUM_CHILD).Distinct()], excluded?.Reason);
    }
}
