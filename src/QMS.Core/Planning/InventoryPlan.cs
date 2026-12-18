using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Storage;

namespace QMS.Core.Planning;

/// <summary>A row of INVENTORY_PLAN: what is expected to come into stock (above 0) or go out of it in a bucket.</summary>
public sealed record InventoryMove(string ITEMNUM, string Warehouse, DateOnly BucketStart, DateOnly BucketEnd, string StockChangeType, double QtyChange);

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
    /// With weekly buckets that begin on Monday, a bucket is a week of the forecast and takes its quantity whole; other
    /// buckets take a week's quantity by the share of its days they hold (a week across two months, half and half by days).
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
            IQueryable<ForecastWeek> forecast = DemandForecast.Weeks(
                source.Lines(), source.Replacements(), source.Table(DemandTypeTable.Name, "ITEMNUM", "Warehouse", "DemandType", "ActivityLevel").AsQueryable<DemandKind>(),
                asOf, p);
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
