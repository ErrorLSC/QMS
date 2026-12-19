using Polars.CSharp.Linq;

namespace QMS.Core.LeadTime;

/// <summary>
/// A delivered PO line, from PO_DELIVERY_HISTORY_RAW. Times are in days: PO entry to invoice, invoice to delivery.
/// <paramref name="IsClosed"/> is Y once the line has all it will get.
/// </summary>
public sealed record Delivery(
    string PONUM, string POLINE, string VendorCode, string Warehouse, string ITEMNUM, DateOnly InvoiceDate, DateOnly ActualDeliveryDate,
    long? PrepareTime, long? TransportTime, string TransportMode, double? ReceivedQty = null, string? IsClosed = null);

/// <summary>A vendor's lead time by a transport mode, in days, as set by hand, from VENDOR_MASTER.</summary>
public sealed record VendorLeadTime(string VendorCode, string TransportMode, long TransportLeadTimeDays);

/// <summary>A vendor by a transport mode: a route of VENDOR_MASTER.</summary>
public sealed record VendorMode(string VendorCode, string TransportMode);

/// <summary>A row of VENDOR_TRANSPORT_STATS: the transport time of a vendor's shipments to a warehouse by a mode.</summary>
public sealed record TransportStats(
    string VendorCode, string TransportMode, string Warehouse, double? MeanTransportLeadTime, double? TransportLeadTimeStd,
    double? ModeTransportLeadTime, double? Q60TransportLeadTime, double? Q90TransportLeadTime, double? SmoothedTransportLeadTime,
    long? SampleCount, double? CostPerKg, double? BaseCharge, DateOnly? LastUpdated);

/// <summary>A transport mode a shipment can be put down to, the days its shipments take, and its group.</summary>
internal sealed record ModeRule(string Mode, int Order, double Low, double High, string Group);

/// <summary>A change of a shipment's mode to another that is allowed, and what it costs a candidate.</summary>
internal sealed record ModeSwitch(string From, string To, int Penalty);

/// <summary>A shipment to put a mode down to, under its own <paramref name="Key"/>.</summary>
internal sealed record Transit(string Key, string VendorCode, string Warehouse, string TransportMode, double? TransportTime);

/// <summary>The mode <paramref name="Key"/>'s shipment is put down to.</summary>
internal sealed record CorrectedMode(string Key, string TransportMode);

/// <summary>
/// Puts each shipment down to the transport mode its transport time fits, as Python's TransportModePredictor did: modes
/// with their usual days, kept apart in groups (domestic, international fast, international middle, slow).
/// </summary>
internal static class TransportModes
{
    public const string Vessel = "Vessel", Air = "Air", Courier = "Courier", Truck = "Truck", Train = "Train";

    /// <summary>
    /// The days a shipment's time may lie from its mode's mean and keep it. Python took 0 in the lead-time stats and 2 in
    /// the delivery behavior; with these rules it makes no difference: a shipment can only switch to a mode of another
    /// group whose usual days hold its time, and those of groups that may switch do not overlap.
    /// </summary>
    public const double Tolerance = 2;

    /// <summary>The modes a shipment can be put down to, in Python's order, which decides between equal candidates.</summary>
    public static readonly ModeRule[] Rules =
    [
        new(Vessel, 0, 15, double.PositiveInfinity, "SLOW"),
        new(Air, 1, 0, 14, "INTERNATIONAL_FAST"),
        new(Courier, 2, 0, 7, "INTERNATIONAL_FAST"),
        new(Truck, 3, 0, 7, "DOMESTIC"),
        new(Train, 4, 5, 10, "DOMESTIC"),
    ];

    private static readonly (string From, string To)[] Prohibited =
    [
        ("DOMESTIC", "INTERNATIONAL_FAST"), ("DOMESTIC", "INTERNATIONAL_MIDDLE"), ("DOMESTIC", "SLOW"),
        ("INTERNATIONAL_FAST", "DOMESTIC"), ("SLOW", "DOMESTIC"),
    ];

    /// <summary>
    /// The switches between two modes that are allowed: not within a group, not between groups kept apart. One within
    /// the international modes costs 50, any other 100.
    /// </summary>
    public static readonly ModeSwitch[] Switches =
    [
        .. from source in Rules
           from target in Rules
           where source.Mode != target.Mode && source.Group != target.Group && !Prohibited.Contains((source.Group, target.Group))
           select new ModeSwitch(source.Mode, target.Mode, (source.Group + target.Group).Contains("INTERNATIONAL") ? 50 : 100),
    ];

    /// <summary>
    /// The mode of each shipment. One whose time lies within its mode's days and within <see cref="Tolerance"/> of
    /// their mean keeps it; any other goes to the allowed mode whose usual days hold its time and whose mean is nearest
    /// (plus the switch's penalty), the earlier on a tie, or keeps its own where there is none.
    /// </summary>
    /// <remarks>
    /// A mode's days for a vendor and warehouse are its usual ones narrowed by <paramref name="stats"/> where they fall
    /// within: the least by the most frequent time, else the smoothed; the most by the 90th percentile. Their mean is the
    /// mean of these shipments in that mode, else that of the stats, else the middle of the usual days.
    /// </remarks>
    /// <param name="meansFrom">The shipments whose mean time per mode counts first; by default <paramref name="transits"/>.</param>
    public static IQueryable<CorrectedMode> Correct(
        IQueryable<Transit> transits, IQueryable<TransportStats> stats, IQueryable<Transit>? meansFrom = null)
    {
        IQueryable<ModeRule> rules = Rules.AsPolarsQueryable();

        var means =
            from t in meansFrom ?? transits
            where t.TransportTime != null
            group t.TransportTime by new { t.VendorCode, t.Warehouse, t.TransportMode } into g
            select new { g.Key.VendorCode, g.Key.Warehouse, g.Key.TransportMode, Mean = g.Average() };

        var fallbacks =
            from m in means
            join r in rules on m.TransportMode equals r.Mode
            where m.Mean >= r.Low && m.Mean <= r.High
            select new { m.VendorCode, m.Warehouse, m.TransportMode, m.Mean };

        var ranges =
            from p in transits.Select(t => new { t.VendorCode, t.Warehouse }).Distinct()
            from r in rules
            join s in stats on new { p.VendorCode, p.Warehouse, r.Mode } equals new { s.VendorCode, s.Warehouse, Mode = s.TransportMode } into found
            from s in found.DefaultIfEmpty()
            join f in fallbacks on new { p.VendorCode, p.Warehouse, r.Mode } equals new { f.VendorCode, f.Warehouse, Mode = f.TransportMode } into fallen
            from f in fallen.DefaultIfEmpty()
            let usual = s == null ? null : s.ModeTransportLeadTime
            let smoothed = s == null ? null : s.SmoothedTransportLeadTime
            let q90 = s == null ? null : s.Q90TransportLeadTime
            let mean = s == null ? null : s.MeanTransportLeadTime
            select new
            {
                p.VendorCode,
                p.Warehouse,
                r.Mode,
                r.Order,
                r.Group,
                Low = usual >= r.Low && usual <= r.High ? usual!.Value : smoothed >= r.Low && smoothed <= r.High ? smoothed!.Value : r.Low,
                High = q90 <= r.High ? q90!.Value : r.High,
                Mean = f != null ? f.Mean!.Value : mean >= r.Low && mean <= r.High ? mean!.Value : (r.Low + r.High) / 2,
                UsualLow = r.Low,
                UsualHigh = r.High,
            };

        // A mode that is none of the rules' has no candidates and stays.
        var own =
            from t in transits
            join r in ranges on new { t.VendorCode, t.Warehouse, Mode = t.TransportMode } equals new { r.VendorCode, r.Warehouse, r.Mode } into ruled
            from r in ruled.DefaultIfEmpty()
            select new
            {
                t.Key,
                t.TransportMode,
                Keeps = r != null && t.TransportTime >= r.Low && t.TransportTime <= r.High && Math.Abs(t.TransportTime!.Value - r.Mean) <= Tolerance,
            };

        var best =
            from t in transits
            join w in Switches.AsPolarsQueryable() on t.TransportMode equals w.From
            join r in ranges on new { t.VendorCode, t.Warehouse, Mode = w.To } equals new { r.VendorCode, r.Warehouse, r.Mode }
            where t.TransportTime >= r.UsualLow && t.TransportTime <= r.UsualHigh
            group new { r.Mode, r.Order, Score = Math.Abs(t.TransportTime!.Value - r.Mean) + w.Penalty + 20 } by t.Key into g
            select new { Key = g.Key, Mode = g.OrderBy(c => c.Score).ThenBy(c => c.Order).First().Mode };

        return
            from o in own
            join b in best on o.Key equals b.Key into chosen
            from b in chosen.DefaultIfEmpty()
            select new CorrectedMode(o.Key, o.Keeps || b == null ? o.TransportMode : b.Mode);
    }

    /// <summary>
    /// The mode each delivery line came by, under the key PONUM|POLINE, as <see cref="Correct"/> puts it down, couriers
    /// counting as air before and after; the mean times per mode are those of the lines as their modes were given.
    /// </summary>
    public static IQueryable<CorrectedMode> AsFlown(IQueryable<Delivery> lines, IQueryable<TransportStats> stats)
    {
        var timed =
            from d in lines
            where d.TransportTime != null
            select new { Key = d.PONUM + "|" + d.POLINE, d.VendorCode, d.Warehouse, d.TransportMode, Time = (double?)d.TransportTime };

        IQueryable<Transit> given = timed.Select(l => new Transit(l.Key, l.VendorCode, l.Warehouse, l.TransportMode, l.Time));
        IQueryable<Transit> transits = timed.Select(l => new Transit(l.Key, l.VendorCode, l.Warehouse, l.TransportMode == Courier ? Air : l.TransportMode, l.Time));

        return
            from c in Correct(transits, stats, given)
            select new CorrectedMode(c.Key, c.TransportMode == Courier ? Air : c.TransportMode);
    }
}
