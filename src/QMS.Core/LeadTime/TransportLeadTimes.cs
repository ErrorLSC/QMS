using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.LeadTime;

public static class TransportLeadTimes
{
    /// <summary>The weight of the latest shipment in <see cref="TransportStats.SmoothedTransportLeadTime"/>.</summary>
    public const double Smoothing = 0.2;

    /// <summary>
    /// The transport times of each vendor's shipments to a warehouse by each mode, from the deliveries up to
    /// <paramref name="asOf"/>: a shipment is what came on one day by one mode, invoiced on one day, its time their mean.
    /// </summary>
    /// <remarks>
    /// Shipments are put down to the mode their time fits first (see <see cref="TransportModes.Correct"/>), by these
    /// shipments and by <paramref name="previous"/>, the stats as they were: Python read them from the table it then
    /// wrote. Percentiles are linear between two shipments, the deviation is the sample deviation (null for one), the most
    /// frequent time the least of those equally frequent. The smoothed time runs through the shipments by invoice date,
    /// delivery date and mode, the latest weighing <see cref="Smoothing"/>.
    /// </remarks>
    public static IQueryable<TransportStats> Of(IQueryable<Delivery> deliveries, IQueryable<TransportStats> previous, DateOnly asOf)
    {
        var shipments =
            from d in deliveries
            where d.ActualDeliveryDate <= asOf
            group d.TransportTime by new { d.Warehouse, d.VendorCode, d.InvoiceDate, d.ActualDeliveryDate, d.TransportMode } into g
            select new
            {
                // Within a vendor and warehouse, keys order as Python's rows did.
                Key = g.Key.Warehouse + "|" + g.Key.VendorCode + "|" + g.Key.InvoiceDate.ToString("yyyy-MM-dd") + "|"
                    + g.Key.ActualDeliveryDate.ToString("yyyy-MM-dd") + "|" + g.Key.TransportMode,
                g.Key.Warehouse,
                g.Key.VendorCode,
                g.Key.TransportMode,
                Time = g.Average(t => (double?)t),
            };

        IQueryable<Transit> transits = shipments.Select(s => new Transit(s.Key, s.VendorCode, s.Warehouse, s.TransportMode, s.Time));

        var corrected =
            from s in shipments
            join c in TransportModes.Correct(transits, previous) on s.Key equals c.Key
            where s.Time != null
            let key = new { s.Warehouse, s.VendorCode, c.TransportMode }
            select new
            {
                s.Warehouse,
                s.VendorCode,
                c.TransportMode,
                Time = s.Time!.Value,
                Deviation = s.Time!.Value.Std().Over(key),
                After = s.Key.Rank(RankMethod.Ordinal, true).Over(key) - 1,
            };

        var counts =
            from c in corrected
            group c by new { c.Warehouse, c.VendorCode, c.TransportMode, c.Time } into g
            select new { g.Key.Warehouse, g.Key.VendorCode, g.Key.TransportMode, g.Key.Time, Count = g.Count() };

        var usual =
            from c in counts
            group c by new { c.Warehouse, c.VendorCode, c.TransportMode } into g
            select new { g.Key.Warehouse, g.Key.VendorCode, g.Key.TransportMode, Time = g.OrderByDescending(x => x.Count).ThenBy(x => x.Time).First().Time };

        var sums =
            from c in corrected
            let weight = (c.After == c.After.Max().Over(new { c.Warehouse, c.VendorCode, c.TransportMode }) ? 1 : Smoothing) * Math.Pow(1 - Smoothing, c.After)
            group new { c.Time, c.Deviation, Weighted = weight * c.Time } by new { c.Warehouse, c.VendorCode, c.TransportMode } into g
            select new
            {
                g.Key.Warehouse,
                g.Key.VendorCode,
                g.Key.TransportMode,
                Mean = g.Average(x => x.Time),
                Deviation = g.Max(x => x.Deviation),
                Q60 = g.Select(x => x.Time).Quantile(0.6, QuantileMethod.Linear),
                Q90 = g.Select(x => x.Time).Quantile(0.9, QuantileMethod.Linear),
                Smoothed = g.Sum(x => x.Weighted),
                Count = g.Count(),
            };

        return
            from s in sums
            join u in usual on new { s.Warehouse, s.VendorCode, s.TransportMode } equals new { u.Warehouse, u.VendorCode, u.TransportMode }
            orderby s.VendorCode, s.TransportMode, s.Warehouse
            select new TransportStats(
                s.VendorCode, s.TransportMode, s.Warehouse, s.Mean, s.Deviation, u.Time, s.Q60, s.Q90, s.Smoothed, s.Count, null, null, asOf);
    }
}
