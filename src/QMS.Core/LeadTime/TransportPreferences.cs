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
        var counts =
            from d in deliveries
            where d.ActualDeliveryDate <= asOf
            join c in TransportModes.AsFlown(deliveries.Where(d => d.ActualDeliveryDate <= asOf), stats, 0) on d.PONUM + "|" + d.POLINE equals c.Key
            group d.ActualDeliveryDate by new { d.ITEMNUM, d.Warehouse, d.VendorCode, Mode = c.TransportMode } into g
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
