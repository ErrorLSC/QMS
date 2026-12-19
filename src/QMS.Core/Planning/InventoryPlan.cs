using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Storage;

namespace QMS.Core.Planning;

/// <summary>A row of INVENTORY_PLAN: what is expected to come into stock (above 0) or go out of it in a bucket.</summary>
public sealed record InventoryMove(string ITEMNUM, string Warehouse, DateOnly BucketStart, DateOnly BucketEnd, string StockChangeType, double QtyChange);

/// <summary>
/// The inventory plan in the buckets of a level (<paramref name="Granularity"/>, <see cref="InventoryPlan.InBuckets(IQueryable{InventoryMove}, IQueryable{CalendarDay})"/>): <paramref name="Incomplete"/>
/// where the plan holds only part of the bucket (begun before the as-of, or ending past the horizon).
/// </summary>
public sealed record InventoryBucket(
    string Granularity, string ITEMNUM, string Warehouse, DateOnly BucketStart, DateOnly BucketEnd, bool Incomplete, string StockChangeType, double QtyChange);

/// <summary>What an inventory plan wrote: the calendar and the plan, and the ETAs after the horizon, which it leaves out.</summary>
public sealed record InventoryPlanRun(TableReplacement Calendar, TableReplacement Plan, long EtasBeyond, DateOnly HorizonEnd, DateOnly? LastEta);

/// <summary>The stock movements to expect over the planning horizon: the ETAs coming in and the forecast going out, by bucket of the plan's calendar.</summary>
public static class InventoryPlan
{
    public const string Name = "INVENTORY_PLAN", Inbound = "ETAInbound", Demand = "ForecastDemand";

    /// <summary>The columns that identify a row: an item's move of a kind in a bucket.</summary>
    public static readonly string[] Key = ["ITEMNUM", "Warehouse", "BucketStart", "StockChangeType"];

    /// <summary>
    /// The movements from <paramref name="asOf"/> to the end of <paramref name="calendar"/>: each ETA's quantity in the
    /// bucket of its day, an overdue one in the as-of's; and the forecast's, as consumption, each week spread evenly over
    /// its seven days and summed by bucket, from the week after the as-of's. By item, warehouse, bucket and kind; a movement
    /// of nothing is left out, and so is an ETA after the calendar's end (the horizon's).
    /// </summary>
    /// <remarks>
    /// The buckets are the calendar's partial weeks. A partial week that is a whole Monday week takes its forecast week's
    /// quantity whole; others take a week's quantity by the share of its days they hold (a week across two months, by days).
    /// </remarks>
    public static IQueryable<InventoryMove> Of(IQueryable<EtaRow> etas, IQueryable<ForecastWeek> forecast, IQueryable<CalendarDay> calendar, DateOnly asOf)
    {
        var inbound =
            from e in etas
            join d in calendar on (e.ETA_Date < asOf ? asOf : e.ETA_Date) equals d.Date
            select new { e.ITEMNUM, e.Warehouse, d.BucketStart, d.BucketEnd, Kind = Inbound, Quantity = e.InTransitQty };

        // The days of each forecast week in each bucket.
        var shares =
            from d in calendar
            where d.Step >= 1
            group d by new { d.Step, d.BucketStart, d.BucketEnd } into g
            select new { g.Key.Step, g.Key.BucketStart, g.Key.BucketEnd, Days = g.Count() };

        var outbound =
            from f in forecast
            join s in shares on (long)f.Step equals s.Step
            let quantity = f.Quantity ?? 0
            select new { f.ITEMNUM, f.Warehouse, s.BucketStart, s.BucketEnd, Kind = Demand, Quantity = -(s.Days == 7 ? quantity : quantity * s.Days / 7.0) };

        return
            from m in inbound.Concat(outbound)
            group m.Quantity by new { m.ITEMNUM, m.Warehouse, m.BucketStart, m.BucketEnd, m.Kind } into g
            let total = g.Sum()
            where total != 0
            orderby g.Key.ITEMNUM, g.Key.Warehouse, g.Key.BucketStart, g.Key.Kind
            select new InventoryMove(g.Key.ITEMNUM, g.Key.Warehouse, g.Key.BucketStart, g.Key.BucketEnd, g.Key.Kind, total);
    }

    /// <summary>
    /// The plan kept by partial week (<paramref name="plan"/>, of <paramref name="calendar"/>'s day) in the buckets of
    /// every level at once (<see cref="Buckets.All"/>, as <see cref="InventoryBucket.Granularity"/>): each partial week's
    /// movements added into its week's and its month's by one grouping of several sets (GROUPING SETS), each bucket marked
    /// where the calendar holds only some of its days.
    /// </summary>
    public static IQueryable<InventoryBucket> InBuckets(IQueryable<InventoryMove> plan, IQueryable<CalendarDay> calendar)
    {
        // Each level's buckets, with whether the calendar holds all their days: one grouping of three sets.
        var spans = calendar
            // Nullable keys: a key outside a set's level is null in its groups.
            .GroupBy(d => new
            {
                BucketStart = (DateOnly?)d.BucketStart, BucketEnd = (DateOnly?)d.BucketEnd, WeekStart = (DateOnly?)d.WeekStart, WeekEnd = (DateOnly?)d.WeekEnd,
                MonthStart = (DateOnly?)d.MonthStart, MonthEnd = (DateOnly?)d.MonthEnd,
            }, d => d.Date)
            .GroupingSets(k => new { k.BucketStart, k.BucketEnd }, k => new { k.WeekStart, k.WeekEnd }, k => new { k.MonthStart, k.MonthEnd })
            .Select(g => new
            {
                Granularity = g.Key.BucketStart != null ? Buckets.PartialWeek : g.Key.WeekStart != null ? Buckets.Week : Buckets.Month,
                Start = g.Key.BucketStart ?? g.Key.WeekStart ?? g.Key.MonthStart,
                End = g.Key.BucketEnd ?? g.Key.WeekEnd ?? g.Key.MonthEnd,
                First = g.Min(),
                Last = g.Max(),
            });
        var kept = calendar.Select(d => new { d.BucketStart, d.WeekStart, d.MonthStart }).Distinct();

        // The movements of each partial week into the three levels: one grouping of three sets again.
        var added =
            (from m in plan
             join k in kept on m.BucketStart equals k.BucketStart
             select new { m.ITEMNUM, m.Warehouse, m.StockChangeType, m.QtyChange, k.BucketStart, k.WeekStart, k.MonthStart })
            .GroupBy(x => new
            {
                x.ITEMNUM, x.Warehouse, x.StockChangeType, BucketStart = (DateOnly?)x.BucketStart, WeekStart = (DateOnly?)x.WeekStart,
                MonthStart = (DateOnly?)x.MonthStart,
            }, x => x.QtyChange)
            .GroupingSets(
                k => new { k.ITEMNUM, k.Warehouse, k.StockChangeType, k.BucketStart },
                k => new { k.ITEMNUM, k.Warehouse, k.StockChangeType, k.WeekStart },
                k => new { k.ITEMNUM, k.Warehouse, k.StockChangeType, k.MonthStart })
            .Select(g => new
            {
                g.Key.ITEMNUM,
                g.Key.Warehouse,
                g.Key.StockChangeType,
                Granularity = g.Key.BucketStart != null ? Buckets.PartialWeek : g.Key.WeekStart != null ? Buckets.Week : Buckets.Month,
                Start = g.Key.BucketStart ?? g.Key.WeekStart ?? g.Key.MonthStart,
                Quantity = g.Sum(),
            });

        return
            from a in added
            join s in spans on new { a.Granularity, a.Start } equals new { s.Granularity, s.Start }
            orderby a.Granularity, a.ITEMNUM, a.Warehouse, a.Start, a.StockChangeType
            select new InventoryBucket(
                s.Granularity, a.ITEMNUM, a.Warehouse, s.Start!.Value, s.End!.Value, s.First > s.Start || s.Last < s.End, a.StockChangeType, a.Quantity);
    }

    /// <summary>The plan kept by partial week in the buckets of one <paramref name="bucket"/> level (see <see cref="InBuckets(IQueryable{InventoryMove}, IQueryable{CalendarDay})"/>).</summary>
    /// <exception cref="ArgumentException">The bucket is not one of <see cref="Buckets.All"/>.</exception>
    public static IQueryable<InventoryBucket> InBuckets(IQueryable<InventoryMove> plan, IQueryable<CalendarDay> calendar, string bucket) =>
        Buckets.All.Contains(bucket)
            ? InBuckets(plan, calendar).Where(b => b.Granularity == bucket)
            : throw new ArgumentException($"There is no bucket {bucket}: {string.Join(", ", Buckets.All)}.", nameof(bucket));

    /// <summary>
    /// Makes the plan's calendar as of <paramref name="asOf"/> over the planning horizon, and the movements from
    /// PO_ETA_RECOMMENDATION and the forecast of the classification stored (as MRP computes it); puts both in place of
    /// their tables' rows.
    /// </summary>
    public static InventoryPlanRun Update(ITableStore store, DateOnly asOf, ForecastParams? settings = null, CalendarSettings? calendarSettings = null)
    {
        ForecastParams p = settings ?? new();
        InventoryPlanRun? run = null;
        store.Step(() =>
        {
            using Sources source = new(store);
            using DataFrame calendar = PlanCalendar.Of(asOf, p.HorizonWeeks, calendarSettings);
            IQueryable<DemandLine> lines = source.Lines();
            IQueryable<Replacement> replacements = source.Replacements();
            // As MRP plans it: the forecast less what the known orders consumed, and the orders not allocated (see ForecastConsumption).
            IQueryable<ForecastWeek> forecast = ForecastConsumption.Of(
                source.CustomerOrders(), lines, replacements,
                DemandForecast.Weeks(lines, replacements, source.Table(DemandTypeTable.Name, "ITEMNUM", "Warehouse", "DemandType", "ActivityLevel").AsQueryable<DemandKind>(), asOf, p),
                asOf, p, source.OnHand()).With(source.PlannedTransfers()).Planned;
            IQueryable<EtaRow> etas = source.Table(EtaTable.Name).AsQueryable<EtaRow>();
            using DataFrame moves = Of(etas, forecast, calendar.AsQueryable<CalendarDay>(), asOf).ToDataFrame();

            DateOnly end = PlanCalendar.HorizonEnd(asOf, p.HorizonWeeks);
            DateOnly[] beyond = [.. etas.Where(e => e.ETA_Date > end).Select(e => e.ETA_Date)];
            TableReplacement days = store.Replace(PlanCalendar.Name, calendar, new(PlanCalendar.Key));
            TableReplacement plan = store.Replace(Name, moves, new(Key));
            run = new(days, plan, beyond.Length, end, beyond.Length == 0 ? null : beyond.Max());
        });
        return run!;
    }
}
