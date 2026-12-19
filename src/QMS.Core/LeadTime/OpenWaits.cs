using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Eta;

namespace QMS.Core.LeadTime;

/// <summary>
/// How long a PO line waited from its entry to its last invoice: <paramref name="Days"/>, or where not <paramref name="Done"/>
/// as of the day it is seen from, at least as long.
/// </summary>
public sealed record LineWait(string ITEMNUM, string Warehouse, string VendorCode, long Days, bool Done);

/// <summary>The days within which 60 and 90 % of an item's lines are invoiced (<see cref="OpenWaits.Quantiles"/>).</summary>
public sealed record WaitQuantiles(string ITEMNUM, string Warehouse, string VendorCode, double Q60, double Q90);

/// <summary>
/// Prepare times that count the PO lines still waiting. Of those delivered alone, the slow are missing: they are not there yet,
/// and the shorter the history, the more of them. How long an open line will take is not known, but that it takes at least as
/// long as it has waited is (it is censored); Kaplan and Meier's curve takes just that into account.
/// </summary>
public static class OpenWaits
{
    /// <summary>
    /// What the vendor's lines to the warehouse weigh beside an item's own, in lines: most items have one or two, which say
    /// little alone. 1 to 8 did alike on the orders placed after seven cuts; not fitted closer.
    /// </summary>
    public const double VendorLines = 4;

    /// <summary>The deviation a share may have from the summing of floats and still be reached.</summary>
    private const double Dust = 1e-9;

    private sealed record Piece(string PONUM, string Base, string ITEMNUM, string Warehouse, string VendorCode, DateOnly Entry, DateOnly? Invoice);

    /// <summary>
    /// The wait of every PO line entered up to <paramref name="asOf"/>, as it was known on that day: done with its last batch's
    /// invoice, delivered or on its way; a line with a batch to come, or one invoiced later than that day, waits still.
    /// </summary>
    /// <param name="deliveries">All deliveries, those after the day too: what came later was open on it.</param>
    /// <param name="open">The lines open today. The invoice date of one not shipped is what the vendor promised (<see cref="OpenLine"/>), and not used.</param>
    public static IQueryable<LineWait> Of(IQueryable<Delivery> deliveries, IQueryable<OpenLine> open, DateOnly asOf)
    {
        IQueryable<Piece> came =
            from d in deliveries
            where d.PrepareTime != null
            select new Piece(d.PONUM, d.POLINE.Trim().Split('-')[0], d.ITEMNUM, d.Warehouse, d.VendorCode, d.InvoiceDate.AddDays(-(int)d.PrepareTime!.Value), (DateOnly?)d.InvoiceDate);
        IQueryable<Piece> waiting =
            from o in open
            let shipped = o.InTransitQty > 0 && o.InvoiceDate != null
            where shipped || o.RemainingQty > 0
            select new Piece(o.PONUM, o.POLINE.Trim().Split('-')[0], o.ITEMNUM, o.Warehouse, o.VendorCode, o.POEntryDate, shipped ? o.InvoiceDate : null);
        return
            from p in came.Concat(waiting)
            group p by new { p.PONUM, p.Base, p.ITEMNUM, p.Warehouse, p.VendorCode } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, g.Key.VendorCode, Entry = g.Min(p => p.Entry), Last = g.Max(p => p.Invoice), Open = g.Count(p => p.Invoice == null) } into l
            where l.Entry <= asOf
            let done = l.Open == 0 && l.Last != null && l.Last.Value <= asOf
            select new LineWait(l.ITEMNUM, l.Warehouse, l.VendorCode, (done ? l.Last!.Value.DayNumber : asOf.DayNumber) - l.Entry.DayNumber, done);
    }

    /// <summary>
    /// The least days by which the curve has 60 and 90 % of the lines done, of each of <paramref name="items"/>: its own lines
    /// and its vendor's to the warehouse, which weigh <paramref name="vendorLines"/> lines together.
    /// </summary>
    /// <remarks>
    /// The share still waiting after a day is the product, over the days up to it, of 1 less those done on the day over those
    /// waiting until then; a line open since as many days leaves after those done that day. Where the curve ends before the
    /// share is reached, as most lines wait still, the longest wait that ended: the least the answer can be.
    /// </remarks>
    public static IQueryable<WaitQuantiles> Quantiles(IQueryable<LineWait> waits, IQueryable<ItemSupply> items, double vendorLines = VendorLines)
    {
        var own =
            from w in waits
            group w by new { w.ITEMNUM, w.Warehouse, w.VendorCode, w.Days } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, g.Key.VendorCode, g.Key.Days, Done = (double)g.Count(w => w.Done), Left = (double)g.Count() };
        var all =
            from w in waits
            group w by new { w.Warehouse, w.VendorCode } into g
            select new { g.Key.Warehouse, g.Key.VendorCode, Lines = (double)g.Count() };
        var vendor =
            from w in waits
            join a in all on new { w.Warehouse, w.VendorCode } equals new { a.Warehouse, a.VendorCode }
            group new { w.Done, a.Lines } by new { w.Warehouse, w.VendorCode, w.Days } into g
            select new { g.Key.Warehouse, g.Key.VendorCode, g.Key.Days, Done = vendorLines * g.Count(w => w.Done) / g.Max(w => w.Lines), Left = vendorLines * g.Count() / g.Max(w => w.Lines) };

        var both =
            (from i in items
             join o in own on new { i.ITEMNUM, i.Warehouse, i.VendorCode } equals new { o.ITEMNUM, o.Warehouse, o.VendorCode }
             select new { i.ITEMNUM, i.Warehouse, i.VendorCode, o.Days, o.Done, o.Left })
            .Concat(
                from i in items
                join v in vendor on new { i.Warehouse, i.VendorCode } equals new { v.Warehouse, v.VendorCode }
                select new { i.ITEMNUM, i.Warehouse, i.VendorCode, v.Days, v.Done, v.Left });
        var days =
            from b in both
            group b by new { b.ITEMNUM, b.Warehouse, b.VendorCode, b.Days } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, g.Key.VendorCode, g.Key.Days, Done = g.Sum(b => b.Done), Left = g.Sum(b => b.Left) };
        var risks =
            from d in days
            let key = new { d.ITEMNUM, d.Warehouse, d.VendorCode }
            // Waiting until the day: all but those that left before it.
            select new { d.ITEMNUM, d.Warehouse, d.VendorCode, d.Days, d.Done, Waiting = d.Left.Sum().Over(key) - d.Left.CumSum().Over(key, d.Days) + d.Left };
        var curve =
            from r in risks
            where r.Done > 0
            select new
            {
                r.ITEMNUM,
                r.Warehouse,
                r.VendorCode,
                r.Days,
                // The logarithm of 0, where all that waited are done, is minus infinity, and the share from then on 0.
                Share = Math.Exp(Math.Log(Math.Max(0, 1 - r.Done / r.Waiting)).CumSum().Over(new { r.ITEMNUM, r.Warehouse, r.VendorCode }, r.Days)),
            };
        return
            from c in curve
            group c by new { c.ITEMNUM, c.Warehouse, c.VendorCode } into g
            let longest = g.Max(c => c.Days)
            select new WaitQuantiles(
                g.Key.ITEMNUM, g.Key.Warehouse, g.Key.VendorCode,
                (double)(g.Min(c => c.Share <= 0.4 + Dust ? (long?)c.Days : null) ?? longest),
                (double)(g.Min(c => c.Share <= 0.1 + Dust ? (long?)c.Days : null) ?? longest));
    }
}
