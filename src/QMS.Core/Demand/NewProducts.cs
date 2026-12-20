using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Network;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>
/// Items planned before anyone ordered them: a planner gives one a forecast (<see cref="ForecastAdjustment"/>), and it is
/// classified (<see cref="Type"/>), forecast and stocked as the others are, so that every later step plans it without
/// knowing. The history takes over by itself: once ordered it is a New Item, then of whatever type its demand is.
/// </summary>
/// <remarks>
/// Where a warehouse is supplied by another, the item is planned there too, with no demand but what it sends: else nobody
/// would buy it. An item whose forecast is over, or ended, and that nobody ordered, is planned no more.
/// </remarks>
public static class NewProducts
{
    /// <summary>The demand type of an item a planner introduced and nobody has ordered yet. A New Item has orders, of a few weeks.</summary>
    public const string Type = "New Product";

    /// <summary>The classes of the items introduced, to go with those of the items ordered, <paramref name="classified"/>: none where no planner's forecast needs one.</summary>
    internal static List<DemandClass> Classes(Sources source, IQueryable<DemandClass> classified, DateOnly asOf, int horizonWeeks)
    {
        ItemPlace[] adjusted = [.. ForecastAdjustments.Reasons(source.ForecastAdjustments, asOf, horizonWeeks).Keys.Select(k => new ItemPlace(k.ITEMNUM, k.Warehouse))];
        if (adjusted.Length == 0) return [];
        string[] items = [.. adjusted.Select(a => a.ITEMNUM).Distinct()];
        HashSet<ItemPlace> known = [.. classified.Where(c => items.Contains(c.ITEMNUM)).Select(c => new ItemPlace(c.ITEMNUM, c.Warehouse)).ToList()],
            kept = [.. source.WarehouseItems().Where(w => items.Contains(w.ITEMNUM)).Select(w => new ItemPlace(w.ITEMNUM, w.Warehouse)).ToList()];
        HashSet<ItemPlace> introduced = [];
        Queue<ItemPlace> waiting = new(adjusted);
        while (waiting.TryDequeue(out ItemPlace? place))
        {
            if (!kept.Contains(place) || known.Contains(place) || !introduced.Add(place)) continue;
            // Who supplies it has to have it.
            foreach (SupplyLane lane in source.Network.Where(l => l.ToWarehouse == place.Warehouse)) waiting.Enqueue(place with { Warehouse = lane.FromWarehouse });
        }
        return [.. introduced.OrderBy(p => p.ITEMNUM, StringComparer.Ordinal).ThenBy(p => p.Warehouse, StringComparer.Ordinal)
            .Select(p => new DemandClass(p.ITEMNUM, p.Warehouse, Type, 0, 1, null, null, null, "Active", asOf))];
    }

    /// <summary>The items introduced, as the run classified them.</summary>
    internal static List<ItemPlace> Introduced(Sources source) =>
        source.Table(DemandTypeTable.Name, "ITEMNUM", "Warehouse", "DemandType", "ActivityLevel").AsQueryable<DemandKind>().Where(k => k.DemandType == Type)
            .Select(k => new ItemPlace(k.ITEMNUM, k.Warehouse)).ToList();

    /// <summary><paramref name="statistic"/> with the weeks of the items introduced, of which their history says nothing; as it is where there are none.</summary>
    internal static IQueryable<ForecastWeek> Weeks(Sources source, IQueryable<ForecastWeek> statistic, int horizonWeeks)
    {
        List<ItemPlace> introduced = Introduced(source);
        return introduced.Count == 0 ? statistic : statistic.Concat(
            introduced.SelectMany(p => Enumerable.Range(1, horizonWeeks).Select(step => new ForecastWeek(p.ITEMNUM, p.Warehouse, DemandForecast.ColdStart, step, null))).AsPolarsQueryable());
    }

    /// <summary>
    /// The safety stocks with those the planners gave for new products, for as long as their forecast holds: of the items
    /// introduced, and of those ordered so lately that the formula keeps none (New Item). Once the formula has one, it counts.
    /// The stock set by hand in the ERP is the least, as for every item. One whose forecast has not begun is not short of it yet: it
    /// is to be there when that begins (<see cref="Stocked"/>).
    /// </summary>
    internal static DataFrame Safeties(Sources source, DataFrame computed, DateOnly asOf, int horizonWeeks)
    {
        Dictionary<ItemPlace, double> given = ForecastAdjustments.Safeties(source.ForecastAdjustments, asOf, horizonWeeks).Where(g => g.Step == 0).ToDictionary(g => new ItemPlace(g.ITEMNUM, g.Warehouse), g => g.Pieces);
        List<ItemPlace> introduced = Introduced(source);
        if (given.Count == 0 && introduced.Count == 0) return computed.Clone();

        using DataFrame gave = DataFrame.From<GivenSafety>([.. given.Select(g => new GivenSafety(g.Key.ITEMNUM, g.Key.Warehouse, g.Value, 0))]);
        using DataFrame ordered = Laid(computed.AsQueryable<ItemSafety>(), source.Table(DemandTypeTable.Name).AsQueryable<DemandClass>(), gave.AsQueryable<GivenSafety>()).ToDataFrame();
        if (introduced.Count == 0) return ordered.Clone();

        string[] items = [.. introduced.Select(p => p.ITEMNUM).Distinct()];
        Dictionary<ItemPlace, long> manual = source.WarehouseItems().Where(w => items.Contains(w.ITEMNUM)).ToList()
            .GroupBy(w => new ItemPlace(w.ITEMNUM, w.Warehouse)).ToDictionary(g => g.Key, g => g.First().WSAFE ?? 0);
        using DataFrame added = DataFrame.From<ItemSafety>([.. introduced.Select(p =>
            new ItemSafety(p.ITEMNUM, p.Warehouse, null, given.GetValueOrDefault(p), Math.Max(given.GetValueOrDefault(p), manual.GetValueOrDefault(p)), asOf))]);
        return DataFrame.Concat([ordered, added]);
    }

    /// <summary>
    /// The demand planned with the first stock of the products whose forecast is still to begin: their safety stock, wanted in the week it
    /// begins. So it is ordered in time for that, by sea where that is in time, and not at once as if it were missing today.
    /// </summary>
    internal static NetForecast Stocked(Sources source, NetForecast net, DateOnly asOf, int horizonWeeks)
    {
        List<GivenSafety> later = [.. ForecastAdjustments.Safeties(source.ForecastAdjustments, asOf, horizonWeeks).Where(g => g.Step > 0 && g.Pieces > 0)];
        if (later.Count == 0) return net;
        string[] items = [.. later.Select(g => g.ITEMNUM).Distinct()];
        HashSet<ItemPlace> takes = [.. source.Table(DemandTypeTable.Name, "ITEMNUM", "Warehouse", "DemandType", "ActivityLevel").AsQueryable<DemandKind>().Where(k => items.Contains(k.ITEMNUM)).ToList()
            .Where(k => k.DemandType is Type or "New Item").Select(k => new ItemPlace(k.ITEMNUM, k.Warehouse))];
        return net.Stocked([.. later.Where(g => takes.Contains(new(g.ITEMNUM, g.Warehouse)))]);
    }

    /// <summary><paramref name="computed"/> with those <paramref name="given"/>, of the New Items the formula keeps none of.</summary>
    public static IQueryable<ItemSafety> Laid(IQueryable<ItemSafety> computed, IQueryable<DemandClass> classes, IQueryable<GivenSafety> given) =>
        from s in computed
        join c in classes.Where(c => c.DemandType == "New Item") on new { s.ITEMNUM, s.Warehouse } equals new { c.ITEMNUM, c.Warehouse } into lately
        from c in lately.DefaultIfEmpty()
        join g in given on new { s.ITEMNUM, s.Warehouse } equals new { g.ITEMNUM, g.Warehouse } into planners
        from g in planners.DefaultIfEmpty()
        let takes = c != null && g != null && s.RecommendedServiceLevel == null
        select new ItemSafety(
            s.ITEMNUM, s.Warehouse, s.RecommendedServiceLevel, takes ? g.Pieces : s.DynamicSafetyStock,
            takes ? Math.Max(s.FinalSafetyStock, g.Pieces) : s.FinalSafetyStock, s.SafetyCalcDate);
}
