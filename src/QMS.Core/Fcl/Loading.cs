using QMS.Core.Demand;

namespace QMS.Core.Fcl;

/// <summary>A row of CONSOLIDATION_LANES: the sea charges a vendor's sailings were planned by (<see cref="Fcl.Lane"/>).</summary>
public sealed record LaneRow(
    string VendorCode, double LclBase, double LclPerTon, double BoxPrice, long BoxKg, long BoxLitres, double Domestic, DateOnly CalcDate)
{
    public Lane ToLane() => new(LclBase, LclPerTon, BoxPrice, BoxKg, BoxLitres, Domestic);
}

/// <summary>
/// Cargo of a vendor's sailings: a PO line not shipped yet, or a line still to be ordered (no <paramref name="PONUM"/>).
/// Weeks count from the as-of's, 0.
/// </summary>
/// <param name="Ready">The week it is taken to be ready: an estimate, the vendor knows better.</param>
/// <param name="InTime">The last week it can sail and meet the first demand it is for; null where none waits for it.</param>
/// <param name="Planned">The week the plan has it sail; null where it counts on none (overdue too long, or ready past the plan).</param>
/// <param name="State">Of a PO line, as in <see cref="OpenCargoLine"/>; of a new one, as in <see cref="ConsolidationLine"/>.</param>
public sealed record LoadLine(
    string Id, string VendorCode, string? PONUM, string? POLINE, string ITEMNUM, string Warehouse, double Quantity, double Kg, double Litres, DateOnly ReadyDate,
    int Ready, int? InTime, int? Planned, string State);

/// <summary>What sails in a week, and what it costs.</summary>
/// <param name="LclKg">The revenue kilograms by LCL: all of them without a box, else what the boxes do not hold.</param>
/// <param name="Fill">The fuller of weight and volume, as a share of its boxes; of one box where all goes LCL.</param>
public sealed record Sailing(int Week, DateOnly Start, int Boxes, long Kg, long Litres, long LclKg, double Freight, double Fill);

/// <summary>
/// The sailings of a consolidation, loaded otherwise than planned: the vendor says what is ready and the planner what goes,
/// and each change is charged as the plan was (<see cref="LotSizing.WeekCost"/>).
/// </summary>
public static class Loading
{
    /// <summary>CONSOLIDATION_LANES, the charges of the sailings' vendors.</summary>
    public const string Lanes = "CONSOLIDATION_LANES";

    public static readonly string[] LaneKey = ["VendorCode"];

    /// <summary>The Monday of a week counted from the as-of's, 0.</summary>
    public static DateOnly Monday(DateOnly asOf, int week) => WeeklyDemand.MondayOf(asOf).AddDays(7 * week);

    /// <summary>The cargo of a day's consolidation, the PO lines first.</summary>
    public static List<LoadLine> Of(IEnumerable<ConsolidationLine> lines, IEnumerable<OpenCargoLine> open, DateOnly asOf) =>
    [
        .. open.Select(o => new LoadLine(
            $"{o.PONUM}|{o.POLINE}", o.VendorCode, o.PONUM, o.POLINE, o.ITEMNUM, o.Warehouse, o.Quantity, o.Kg, o.Litres ?? 0, o.ReadyDate,
            Math.Max(Consolidation.WeekOf(o.ReadyDate, asOf), 0), (int?)o.InTimeWeek, (int?)o.ShipWeek, o.State)),
        .. lines.Select(l =>
        {
            int ready = (int)(l.ShipWeek - l.OrderWeek);
            return new LoadLine(
                $"new|{l.ITEMNUM}|{l.Warehouse}|{l.DueWeek}", l.VendorCode, null, null, l.ITEMNUM, l.Warehouse, l.OrderQty, l.Kg, l.Litres,
                Monday(asOf, ready), ready, (int)l.DueWeek + ready, (int)l.ShipWeek, l.Plan);
        }),
    ];

    /// <summary>The sailings of a lane's <paramref name="lines"/>, each in the week <paramref name="week"/> says (null: in none).</summary>
    public static List<Sailing> Sailings(IEnumerable<LoadLine> lines, Func<LoadLine, int?> week, Lane lane, DateOnly asOf) =>
    [
        .. from l in lines
           let w = week(l)
           where w != null
           group l by w.Value into g
           orderby g.Key
           // Rounded line by line, as the plan counts them.
           let kg = g.Sum(l => (long)Math.Round(l.Kg))
           let litres = g.Sum(l => (long)Math.Round(l.Litres))
           let split = LotSizing.Split(lane, kg, litres)
           let boxes = Math.Max(split.Boxes, 1)
           select new Sailing(
               g.Key, Monday(asOf, g.Key), split.Boxes, kg, litres, split.Revenue, LotSizing.WeekCost(lane, kg, litres) / 100.0,
               Math.Max((double)kg / (boxes * lane.BoxKg), (double)litres / (boxes * lane.BoxLitres))),
    ];
}
