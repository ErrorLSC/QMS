using System.Globalization;
using System.Text.RegularExpressions;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.LeadTime;

namespace QMS.Core.Eta;

/// <summary>
/// An open PO line, from PO_INTRANSIT_RAW. <paramref name="InvoiceDate"/> is the shipment's invoice date once shipped
/// (<paramref name="InTransitQty"/> above 0), before that the date the vendor gave, if any, as the comment says.
/// </summary>
public sealed record OpenLine(
    string PONUM, string POLINE, string ITEMNUM, string Warehouse, string VendorCode, double OrderedQty, double RemainingQty, double InTransitQty,
    DateOnly POEntryDate, DateOnly? InvoiceDate, string TransportMode, string? Comment);

/// <summary>A row of PO_ETA_RECOMMENDATION: when (part of) an open PO line is expected, and how that was found.</summary>
public sealed record EtaRow(
    string ITEMNUM, string Warehouse, string PONUM, string POLINE, string VendorCode, string TransportMode, double InTransitQty, DateOnly ETA_Date,
    string ETA_Flag, string? Fallback_TransportUsed, string? Fallback_TotalLeadUsed, string? Comment, long BatchIndex,
    string? IsFinalBatch, string ETA_Overdue, string? LeadTimeSource = null);

/// <summary>What the ETAs are computed from; <paramref name="Overrides"/> and <paramref name="PrepareOverrides"/>, the transport and the prepare days that come before the measured (none where null).</summary>
public sealed record EtaData(
    IQueryable<OpenLine> Lines, IQueryable<SmartLeadTime> Smart, IQueryable<BatchProfile> Profiles, IQueryable<DeliveryBehavior> Behaviors,
    IQueryable<TransportStats> Transport, IQueryable<VendorLeadTime> Vendors, IQueryable<WarehouseItem> WarehouseItems, IQueryable<Delivery> Deliveries,
    IQueryable<TransportOverride>? Overrides = null, IQueryable<PrepareStats>? Prepare = null,
    IQueryable<PrepareOverride>? PrepareOverrides = null, IQueryable<LaneTransit>? Lanes = null);

public static partial class Etas
{
    public const string Confirmed = "ConfirmedDate", Shipped = "TransportEstimatedDate", Single = "SimulatedSingle", StaticLead = "RouteLeadTime", TransportOnly = "TransportOnly",
        Tail = "TailBatchSimulated", Batch = "BatchSimulated", TailSelfBoot = "TailBatchSimulated_FB_SelfBoot", TailDefault = "TailBatchSimulated_FB_Default";

    /// <summary>The days a shipment by a fast mode (air, courier) takes at most: one out longer is at sea.</summary>
    public const int FastDays = 14;

    private const string Overdue = "ETA overdue! Contact supplier.";

    /// <summary>
    /// A comment that confirms the vendor's date, typed by hand: DELIVERY DATE CONFIRMED (also misspelt, as COFIRMED) or
    /// ESTIMATED DELIVERY DATE. TBC dates are what a vendor promised by word of mouth, and are not believed.
    /// </summary>
    public const string ConfirmedComment = @"^(DEL[A-Z]*\s*DATE\s*C[A-Z]*F[A-Z]*R[A-Z]*M[A-Z]*|EST[A-Z]*\s*DEL[A-Z]*\s*DATE)\W*$";

    [GeneratedRegex(ConfirmedComment)]
    private static partial Regex Confirmation();

    /// <summary>An ETA before it says where its days came from; <paramref name="Prepares"/>: whether they count the prepare days.</summary>
    private sealed record Draft(
        string ITEMNUM, string Warehouse, string PONUM, string POLINE, string VendorCode, string TransportMode, double InTransitQty, DateOnly ETA_Date,
        string ETA_Flag, string? Fallback_TransportUsed, string? Fallback_TotalLeadUsed, string? Comment, long BatchIndex, string? IsFinalBatch, bool Prepares);

    private sealed record Step(int Index);

    /// <summary>The days a mode usually takes, where neither the vendor's shipments nor VENDOR_MASTER say: Python's defaults.</summary>
    private sealed record ModeDays(string Mode, int Days);

    private static readonly ModeDays[] Usual =
        [new(TransportModes.Vessel, 22), new(TransportModes.Air, 7), new(TransportModes.Courier, 3), new(TransportModes.Truck, 3), new(TransportModes.Train, 7)];

    private const int UnknownDays = 7;

    /// <summary>
    /// The ETA of each open line as of <paramref name="asOf"/>, by what is known of it, in this order:
    /// </summary>
    /// <remarks>
    /// <list type="number">
    /// <item>Confirmed (the comment says so, see <see cref="ConfirmedComment"/>): the date the vendor gave; an overdue one
    /// says so in the comment. The date of a TBC line, a promise by word of mouth, is not used.</item>
    /// <item>Shipped (some in transit): the invoice date and the vendor's 60th percentile transport time by the mode,
    /// else the vendor's transport time as set by hand (VENDOR_MASTER), else 7 days (<c>Fallback_TransportUsed</c>). A
    /// fast shipment out more than <see cref="FastDays"/> days is put down to the sea.</item>
    /// <item>Split in progress (some received, some left): the rest in the batches the delivery behavior predicts, the
    /// first an interval after the line's last invoice (with none yet, when prepared), each adding the transport time.
    /// Without a behavior, one batch after the interval of the line's other shipments, or after 7 days.</item>
    /// <item>Likely split (none received, the item batch-prone): the batches of the profile, the first when prepared
    /// (BatchSimulated), in whole pieces.</item>
    /// <item>Else single: the PO date and the smart lead time's 60th percentile, else its route's lead time by the tiers
    /// (RouteLeadTime: <see cref="RouteLeadTimes"/>), else its transport alone where no prepare time is known (TransportOnly). IWI's lead time is not used.</item>
    /// </list>
    /// <para>
    /// Days are whole, rounded up: better late than early. A week is the ISO week, as 2025-29W; an ETA is overdue in a week before
    /// that of <paramref name="asOf"/>. Prepared is the smart lead time's 60th percentile of prepare days, else what the
    /// total lead time leaves after the transport. Couriers are looked up as air in the item tables, which count them so.
    /// Where neither the shipments nor VENDOR_MASTER give a transport time, the mode's usual one: Vessel 22, Air 7,
    /// Courier 3, Truck 3, Train 7 days.
    /// </para>
    /// <para>
    /// Python differed: it shipped a likely split line's first batch on the PO date (the prepare time it meant to add was
    /// no column) and called its batches TailBatchSimulated, with quantities rounded one by one; a tail without a
    /// shipment yet started a whole lead time after the PO date and added the transport again; couriers found no item
    /// rows; the last transport fallback was 7 days for shipments and the most of the mode's days for batches (14 for
    /// the sea); days were cut down to whole ones; a misspelt confirmation was not one; a tail's other shipments were those whose line number began with its own (10 for 1); and a missing
    /// text was written "None".
    /// </para>
    /// </remarks>
    public static IQueryable<EtaRow> Of(EtaData data, DateOnly asOf)
    {
        DateOnly monday = WeeklyDemand.MondayOf(asOf); // an ETA before the week of the as-of date is overdue
        DateOnly today = asOf;

        // The item tables count couriers as air (see TransportModes.AsFlown); Python looked couriers up as such, and found none.
        IQueryable<ModeDays> usual = Usual.AsPolarsQueryable();
        // Each lane's transport days by the three tiers (RouteLeadTimes.Transport): the lines' own modes, and the sea's for a fast line shipped long ago.
        IQueryable<ItemPrepare> prepares = RouteLeadTimes.Prepare(data.Lines.Select(l => new ItemSupply(l.ITEMNUM, l.VendorCode, l.Warehouse)).Distinct(), data.Prepare ?? Array.Empty<PrepareStats>().AsPolarsQueryable(), data.PrepareOverrides);
        IQueryable<LaneTransport> lanes = RouteLeadTimes.Transport(
            data.Lines.Select(l => new VendorLane(l.VendorCode, l.TransportMode, l.Warehouse))
                .Union(data.Lines.Select(l => new VendorLane(l.VendorCode, TransportModes.Vessel, l.Warehouse))),
            data.Transport, data.Vendors, data.Overrides, data.Lanes);

        var flown =
            from l in data.Lines
            select new { Line = l, Mode = l.TransportMode == TransportModes.Courier ? TransportModes.Air : l.TransportMode };

        var prepared =
            from f in flown
            let l = f.Line
            join s in data.Smart on new { f.Line.ITEMNUM, f.Line.Warehouse, f.Line.VendorCode, TransportMode = f.Mode } equals new { s.ITEMNUM, s.Warehouse, s.VendorCode, s.TransportMode } into smart
            from s in smart.DefaultIfEmpty()
            join k in prepares on new { f.Line.ITEMNUM, f.Line.VendorCode, f.Line.Warehouse } equals new { k.ITEMNUM, k.VendorCode, k.Warehouse }
            join b in data.Profiles on new { f.Line.ITEMNUM, f.Line.Warehouse, f.Line.VendorCode, TransportMode = f.Mode } equals new { b.ITEMNUM, b.Warehouse, b.VendorCode, b.TransportMode } into profiled
            from b in profiled.DefaultIfEmpty()
            join h in data.Behaviors on new { f.Line.ITEMNUM, f.Line.Warehouse, f.Line.VendorCode, TransportMode = f.Mode } equals new { h.ITEMNUM, h.Warehouse, h.VendorCode, h.TransportMode } into behaved
            from h in behaved.DefaultIfEmpty()
            join t in lanes on new { l.VendorCode, l.TransportMode, l.Warehouse } equals new { t.VendorCode, t.TransportMode, t.Warehouse } into shipped
            from t in shipped.DefaultIfEmpty()
            join u in usual on l.TransportMode equals u.Mode into typical
            from u in typical.DefaultIfEmpty()
            let comment = (l.Comment ?? "").Trim().ToUpper()
            let smartLead = s == null ? null : s.Q60LeadTime
            let based = t == null ? null : t.BaseDays
            let taken = t == null ? null : t.Days
            select new
            {
                l.PONUM,
                l.POLINE,
                Base = l.POLINE.Split('-')[0],
                l.ITEMNUM,
                l.Warehouse,
                l.VendorCode,
                l.TransportMode,
                l.OrderedQty,
                l.RemainingQty,
                l.InTransitQty,
                l.POEntryDate,
                l.InvoiceDate,
                l.Comment,
                // The smart lead time, else the route's by the tiers, else the transport alone.
                Lead = smartLead ?? (double?)((k.Days ?? 0) + (taken != null ? Math.Ceiling(taken.Value) : u != null ? u.Days : UnknownDays)),
                FallbackTotal = smartLead == null ? "Y" : "N",
                NoPrepare = smartLead == null && k.Days == null,
                Count = b == null ? null : (long?)b.PredictedBatchCount,
                Interval = b == null ? null : (double?)b.PredictedBatchIntervalDays,
                TailRate = b == null ? null : (double?)b.PredictedTailQtyRate,
                MaxBatch = h == null ? null : (double?)h.MaxSingleBatchQty,
                // The days to the first shipment: the smart lead time's prepare, else the route's by the tiers; none known, none.
                Prepare = (int)Math.Ceiling((s == null ? null : s.Q60PrepDays) ?? k.Days ?? 0),
                // A batch's transport: overridden, else measured, else set by hand (RouteLeadTimes.Transport), else the mode's usual days.
                TransportDays = taken != null ? (int)Math.Ceiling(taken.Value) : u != null ? u.Days : UnknownDays,
                Case = Confirmation().IsMatch(comment) ? 1
                    : l.InTransitQty > 0 ? 2
                    : l.RemainingQty > 0 && l.RemainingQty < l.OrderedQty ? 3
                    : b != null && b.IsBatchProne == "Y" ? 4
                    : 5,
            };

        IQueryable<Draft> confirmed =
            from p in prepared
            where p.Case == 1 && p.InvoiceDate != null
            select new Draft(p.ITEMNUM, p.Warehouse, p.PONUM, p.POLINE, p.VendorCode, p.TransportMode, p.RemainingQty, p.InvoiceDate!.Value,
                Confirmed, null, null, p.Comment ?? "", 0, null, false);

        var atSea =
            from p in prepared
            where p.Case == 2 && p.InvoiceDate != null
            let fast = p.TransportMode == TransportModes.Air || p.TransportMode == TransportModes.Courier || p.TransportMode == "International Truck"
            select new
            {
                p.ITEMNUM, p.Warehouse, p.PONUM, p.POLINE, p.VendorCode, p.InTransitQty, Invoiced = p.InvoiceDate!.Value,
                Mode = fast && today.DayNumber - p.InvoiceDate!.Value.DayNumber > FastDays ? TransportModes.Vessel : p.TransportMode,
            };

        IQueryable<Draft> inTransit =
            from a in atSea
            join t in lanes on new { a.VendorCode, TransportMode = a.Mode, a.Warehouse } equals new { t.VendorCode, t.TransportMode, t.Warehouse } into shipped
            from t in shipped.DefaultIfEmpty()
            join u in usual on a.Mode equals u.Mode into typical
            from u in typical.DefaultIfEmpty()
            let taken = t == null ? null : t.Days
            let days = taken ?? (u != null ? u.Days : UnknownDays)
            select new Draft(a.ITEMNUM, a.Warehouse, a.PONUM, a.POLINE, a.VendorCode, a.Mode, a.InTransitQty, a.Invoiced.AddDays((int)Math.Ceiling(days)),
                Shipped, t == null || t.Source == RouteLeadTimes.FromMaster || t.Source == RouteLeadTimes.None ? "Y" : "N", null, null, 0, null, false);

        IQueryable<Draft> single =
            from p in prepared
            where p.Case == 5 && p.Lead != null
            select new Draft(p.ITEMNUM, p.Warehouse, p.PONUM, p.POLINE, p.VendorCode, p.TransportMode, p.RemainingQty, p.POEntryDate.AddDays((int)Math.Ceiling(p.Lead!.Value)),
                p.NoPrepare ? TransportOnly : p.FallbackTotal == "Y" ? StaticLead : Single, null, p.FallbackTotal, p.Comment, 0, null, true);

        // The last invoice of each line (its number before a dash), delivered or vendor's date.
        var invoiced =
            (from d in data.Deliveries select new { d.PONUM, Base = d.POLINE.Split('-')[0], Invoiced = d.InvoiceDate })
            .Concat(from l in data.Lines where l.InvoiceDate != null select new { l.PONUM, Base = l.POLINE.Split('-')[0], Invoiced = l.InvoiceDate!.Value });
        var lastInvoiced =
            from i in invoiced
            group i.Invoiced by new { i.PONUM, i.Base } into g
            select new { g.Key.PONUM, g.Key.Base, Last = g.Max() };

        // The interval between the first two invoices of a line's other shipments, for a tail without a behavior.
        var others =
            from p in prepared
            where p.Case == 3
            join l in data.Lines on new { p.PONUM, p.Base } equals new { l.PONUM, Base = l.POLINE.Split('-')[0] }
            where l.POLINE != p.POLINE && l.InvoiceDate != null
            select new { p.PONUM, p.POLINE, Invoiced = l.InvoiceDate!.Value };
        var firsts =
            from o in others
            group o.Invoiced by new { o.PONUM, o.POLINE } into g
            select new { g.Key.PONUM, g.Key.POLINE, Count = g.Count(), First = g.Min() };
        var selfBoot =
            from f in firsts
            where f.Count >= 2
            join o in others on new { f.PONUM, f.POLINE } equals new { o.PONUM, o.POLINE }
            group new { o.Invoiced, f.First } by new { f.PONUM, f.POLINE } into g
            let ties = g.Count(x => x.Invoiced == x.First)
            select new
            {
                g.Key.PONUM,
                g.Key.POLINE,
                Interval = ties >= 2 ? 0 : g.Where(x => x.Invoiced > x.First).Min(x => x.Invoiced).DayNumber - g.Max(x => x.First).DayNumber,
            };

        var tails =
            from p in prepared
            where p.Case == 3
            join d in lastInvoiced on new { p.PONUM, p.Base } equals new { d.PONUM, d.Base } into lasts
            from d in lasts.DefaultIfEmpty()
            join s in selfBoot on new { p.PONUM, p.POLINE } equals new { s.PONUM, s.POLINE } into booted
            from s in booted.DefaultIfEmpty()
            let behaves = p.Count != null && p.FallbackTotal != "Y"
            let total = (long)Math.Round(p.RemainingQty)
            let count = behaves ? Math.Max(p.Count ?? 1, 1) : 1
            let least = behaves ? (long)(p.MaxBatch ?? 0) : 10
            let batches = total <= least || count <= 1 || total / count == 0 ? 1 : count
            where total > 0
            select new
            {
                p.ITEMNUM, p.Warehouse, p.PONUM, p.POLINE, p.VendorCode, p.TransportMode, p.TransportDays,
                // After the last shipment; with none yet, the first ships when prepared.
                From = d != null ? d.Last : p.POEntryDate.AddDays(p.Prepare),
                HasShipped = d != null,
                Interval = behaves ? (p.Interval == null || (int)Math.Ceiling(p.Interval!.Value) == 0 ? 7 : (int)Math.Ceiling(p.Interval!.Value)) : s != null ? s.Interval : 7,
                Flag = behaves ? Tail : s != null ? TailSelfBoot : TailDefault,
                Total = total,
                Batches = batches,
                Each = total / batches,
            };

        int most = 64;
        IQueryable<Step> steps = Enumerable.Range(1, most).Select(i => new Step(i)).AsPolarsQueryable();

        IQueryable<Draft> tailBatches =
            from t in tails
            from i in steps
            where i.Index <= t.Batches
            let last = i.Index == t.Batches
            select new Draft(t.ITEMNUM, t.Warehouse, t.PONUM, t.POLINE + "-" + i.Index, t.VendorCode, t.TransportMode,
                last ? t.Total - t.Each * (t.Batches - 1) : t.Each,
                t.From.AddDays(t.Interval * (t.HasShipped ? i.Index : i.Index - 1) + t.TransportDays),
                t.Flag, null, null, null, i.Index, last ? "Y" : "N", !t.HasShipped);

        // Whole pieces: no more batches than pieces; the last takes the tail's share (one at least, and room for one in
        // each other), the others share the rest, the last of them what is left over.
        var likely =
            from p in prepared
            where p.Case == 4
            let total = (long)Math.Round(p.RemainingQty)
            let count = Math.Min(Math.Max(p.Count ?? 1, 1), Math.Max(total, 1))
            let rate = p.TailRate ?? 0
            let split = rate > 0 && count >= 2
            let tailQty = split ? Math.Min(Math.Max((long)Math.Round(total * rate), 1), total - (count - 1)) : 0
            let front = total - tailQty
            let fronts = split ? count - 1 : count
            where total > 0
            select new
            {
                p.ITEMNUM, p.Warehouse, p.PONUM, p.POLINE, p.VendorCode, p.TransportMode, p.TransportDays,
                Start = p.POEntryDate.AddDays(p.Prepare),
                Count = count,
                Interval = p.Interval == null || (int)Math.Ceiling(p.Interval!.Value) == 0 ? 7 : (int)Math.Ceiling(p.Interval!.Value),
                Split = split,
                TailQty = tailQty,
                Fronts = fronts,
                Each = front / fronts,
                Rest = front - front / fronts * (fronts - 1),
            };

        IQueryable<Draft> likelyBatches =
            from b in likely
            from i in steps
            where i.Index <= b.Count
            let last = i.Index == b.Count
            select new Draft(b.ITEMNUM, b.Warehouse, b.PONUM, b.Count > 1 ? b.POLINE + "-" + i.Index : b.POLINE, b.VendorCode, b.TransportMode,
                last && b.Split ? b.TailQty : i.Index == b.Fronts ? b.Rest : b.Each,
                b.Start.AddDays((i.Index - 1) * b.Interval + b.TransportDays),
                Batch, null, null, null, i.Index, last ? "Y" : "N", true);

        return
            from r in confirmed.Concat(inTransit).Concat(tailBatches).Concat(likelyBatches).Concat(single)
            join t in lanes on new { r.VendorCode, r.TransportMode, r.Warehouse } equals new { t.VendorCode, t.TransportMode, t.Warehouse } into used
            from t in used.DefaultIfEmpty()
            join k in prepares on new { r.ITEMNUM, r.VendorCode, r.Warehouse } equals new { k.ITEMNUM, k.VendorCode, k.Warehouse }
            let manual = k.Why != null && r.Prepares ? "prepare " + k.Source + ", " : ""
            let overdue = r.ETA_Date < monday
            orderby r.PONUM, r.POLINE, r.ITEMNUM, r.Warehouse
            select new EtaRow(
                r.ITEMNUM, r.Warehouse, r.PONUM, r.POLINE, r.VendorCode, r.TransportMode, r.InTransitQty, r.ETA_Date, r.ETA_Flag,
                r.Fallback_TransportUsed, r.Fallback_TotalLeadUsed, r.ETA_Flag == Confirmed && overdue ? r.Comment + Overdue : r.Comment,
                r.BatchIndex, r.IsFinalBatch, overdue ? "True" : "False",
                // Where the days came from: the vendor's date, else the prepare days where overridden, and the lane's transport.
                r.ETA_Flag == Confirmed ? "vendor's date" : r.ETA_Flag == TransportOnly ? "no prepare time known: transport only"
                    : t == null ? manual + "transport mode's usual days" : manual + "transport " + t.Source + (t.Why == null ? "" : " (" + t.Why + ")"));
    }
}
