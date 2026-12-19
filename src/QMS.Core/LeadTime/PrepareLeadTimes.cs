using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Eta;

namespace QMS.Core.LeadTime;

/// <summary>A row of ITEM_PREPARE_LT_STATS: the days from PO entry to invoice of an item's last batches from a vendor.</summary>
public sealed record PrepareStats(
    string ITEMNUM, string VendorCode, string Warehouse, double? MeanPrepDays, double? PrepStd, double? ModePrepDays, double? Q60PrepDays,
    double? Q90PrepDays, double? ExpSmoothPrepDays, long SampleCount, DateOnly? LastUpdated);

public static class PrepareLeadTimes
{
    /// <summary>The weight of the latest batch in <see cref="PrepareStats.ExpSmoothPrepDays"/>.</summary>
    public const double Smoothing = 0.3;

    /// <summary>
    /// The prepare times of each item from each vendor to a warehouse, from the deliveries up to <paramref name="asOf"/>:
    /// of each PO line (its number before a dash), the batch invoiced last.
    /// </summary>
    /// <remarks>
    /// Batches invoiced on the same day go by line number, the highest last: Python sorted by invoice date alone, with an
    /// unstable sort. Percentiles are linear, the deviation the sample deviation (null for one), the most frequent time the
    /// least of those equally frequent. The smoothed time runs through the batches by invoice date, PO and line, the latest
    /// weighing <see cref="Smoothing"/>.
    /// </remarks>
    public static IQueryable<PrepareStats> Of(IQueryable<Delivery> deliveries, DateOnly asOf) => Delivered(deliveries, asOf).OrderBy(s => s.ITEMNUM).ThenBy(s => s.VendorCode).ThenBy(s => s.Warehouse);

    /// <summary>
    /// The same with the percentiles of <see cref="OpenWaits"/>, which count the lines still waiting too and lean on the
    /// vendor's others: what the planning takes. The other figures, and the count, are those of the deliveries.
    /// </summary>
    public static IQueryable<PrepareStats> Of(IQueryable<Delivery> deliveries, IQueryable<OpenLine> open, DateOnly asOf)
    {
        IQueryable<PrepareStats> delivered = Delivered(deliveries, asOf);
        IQueryable<WaitQuantiles> waits = OpenWaits.Quantiles(OpenWaits.Of(deliveries, open, asOf), delivered.Select(s => new ItemSupply(s.ITEMNUM, s.VendorCode, s.Warehouse)));
        return
            from s in delivered
            join w in waits on new { s.ITEMNUM, s.Warehouse, s.VendorCode } equals new { w.ITEMNUM, w.Warehouse, w.VendorCode } into found
            from w in found.DefaultIfEmpty()
            orderby s.ITEMNUM, s.VendorCode, s.Warehouse
            select new PrepareStats(
                s.ITEMNUM, s.VendorCode, s.Warehouse, s.MeanPrepDays, s.PrepStd, s.ModePrepDays, w == null ? s.Q60PrepDays : w.Q60, w == null ? s.Q90PrepDays : w.Q90,
                s.ExpSmoothPrepDays, s.SampleCount, s.LastUpdated);
    }

    private static IQueryable<PrepareStats> Delivered(IQueryable<Delivery> deliveries, DateOnly asOf)
    {
        var batches =
            from d in deliveries
            where d.ActualDeliveryDate <= asOf
            let line = d.POLINE.Trim()
            let key = new { d.PONUM, Base = line.Split('-')[0] }
            // A key that orders batches as they came: invoice date, then line.
            let order = d.InvoiceDate.ToString("yyyy-MM-dd") + "|" + d.PONUM + "|" + line
            select new { d.ITEMNUM, d.Warehouse, d.VendorCode, d.PrepareTime, Order = order, Last = order == order.Max().Over(key) };

        var last =
            from b in batches
            where b.Last && b.PrepareTime != null
            let key = new { b.ITEMNUM, b.Warehouse, b.VendorCode }
            select new
            {
                b.ITEMNUM,
                b.Warehouse,
                b.VendorCode,
                Time = (double)b.PrepareTime!.Value,
                Deviation = ((double)b.PrepareTime!.Value).Std().Over(key),
                After = b.Order.Rank(RankMethod.Ordinal, true).Over(key) - 1,
            };

        var usual =
            from c in last
            group c by new { c.ITEMNUM, c.Warehouse, c.VendorCode, c.Time } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, g.Key.VendorCode, g.Key.Time, Count = g.Count() } into c
            group c by new { c.ITEMNUM, c.Warehouse, c.VendorCode } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, g.Key.VendorCode, Time = g.OrderByDescending(x => x.Count).ThenBy(x => x.Time).First().Time };

        var sums =
            from c in last
            let weight = (c.After == c.After.Max().Over(new { c.ITEMNUM, c.Warehouse, c.VendorCode }) ? 1 : Smoothing) * Math.Pow(1 - Smoothing, c.After)
            group new { c.Time, c.Deviation, Weighted = weight * c.Time } by new { c.ITEMNUM, c.Warehouse, c.VendorCode } into g
            select new
            {
                g.Key.ITEMNUM,
                g.Key.Warehouse,
                g.Key.VendorCode,
                Mean = g.Average(x => x.Time),
                Deviation = g.Max(x => x.Deviation),
                Q60 = g.Select(x => x.Time).Quantile(0.6, QuantileMethod.Linear),
                Q90 = g.Select(x => x.Time).Quantile(0.9, QuantileMethod.Linear),
                Smoothed = g.Sum(x => x.Weighted),
                Count = g.Count(),
            };

        return
            from s in sums
            join u in usual on new { s.ITEMNUM, s.Warehouse, s.VendorCode } equals new { u.ITEMNUM, u.Warehouse, u.VendorCode }
            select new PrepareStats(s.ITEMNUM, s.VendorCode, s.Warehouse, s.Mean, s.Deviation, u.Time, s.Q60, s.Q90, s.Smoothed, s.Count, asOf);
    }
}
