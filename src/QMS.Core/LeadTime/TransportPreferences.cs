using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.LeadTime;

/// <summary>
/// A row of ITEM_TRANSPORT_PREFERENCE: how often an item came from a vendor to a warehouse by a mode, and that share's rank.
/// </summary>
public sealed record TransportPreference(
    string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, long Rank, long Count, double Confidence,
    DateOnly LastUsedDate, DateOnly LastUpdated);

public static class TransportPreferences
{
    /// <summary>
    /// The modes each item came by from each vendor to a warehouse, in the deliveries up to <paramref name="asOf"/>, the
    /// most frequent first (on a tie, by the mode's name), with their share and the last delivery by each.
    /// </summary>
    /// <remarks>
    /// Each delivery is put down to the mode its transport time fits (see <see cref="TransportModes.Correct"/>), by
    /// <paramref name="stats"/> and by the deliveries' mean times as their modes were given. Couriers count as air, before
    /// and after.
    /// </remarks>
    public static IQueryable<TransportPreference> Of(IQueryable<Delivery> deliveries, IQueryable<TransportStats> stats, DateOnly asOf)
    {
        var lines =
            from d in deliveries
            where d.ActualDeliveryDate <= asOf && d.TransportTime != null
            select new { Key = d.PONUM + "|" + d.POLINE, d.ITEMNUM, d.Warehouse, d.VendorCode, d.ActualDeliveryDate, d.TransportMode, Time = (double?)d.TransportTime };

        IQueryable<Transit> given = lines.Select(l => new Transit(l.Key, l.VendorCode, l.Warehouse, l.TransportMode, l.Time));
        IQueryable<Transit> transits = lines.Select(l => new Transit(
            l.Key, l.VendorCode, l.Warehouse, l.TransportMode == TransportModes.Courier ? TransportModes.Air : l.TransportMode, l.Time));

        var counts =
            from l in lines
            join c in TransportModes.Correct(transits, stats, given) on l.Key equals c.Key
            let mode = c.TransportMode == TransportModes.Courier ? TransportModes.Air : c.TransportMode
            group l.ActualDeliveryDate by new { l.ITEMNUM, l.Warehouse, l.VendorCode, Mode = mode } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, g.Key.VendorCode, g.Key.Mode, Count = g.Count(), LastUsed = g.Max() };

        return
            from c in counts
            let key = new { c.ITEMNUM, c.Warehouse, c.VendorCode }
            // Most first, then by name: a key that orders so.
            let order = (1_000_000_000 - c.Count).ToString("D10") + "|" + c.Mode
            orderby c.ITEMNUM, c.Warehouse, c.VendorCode, c.Count descending, c.Mode
            select new TransportPreference(
                c.ITEMNUM,
                c.Warehouse,
                c.VendorCode,
                c.Mode,
                (long)order.Rank(RankMethod.Ordinal).Over(key),
                c.Count,
                (double)c.Count / c.Count.Sum().Over(key),
                c.LastUsed,
                asOf);
    }
}
