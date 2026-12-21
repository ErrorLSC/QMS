using QMS.Core.Demand;

namespace QMS.Core.Fcl;

/// <summary>
/// A row of CONSOLIDATION_LANES: the sea charges a vendor's sailings were planned by (<see cref="Fcl.Lane"/>), and the rules:
/// what holding costs (<see cref="Fcl.Holding"/>), the weeks ready goods may wait, and the weeks planned. The rules are null
/// for the days kept before they were. The container is the cheapest of the lane's; <paramref name="ContainerTypes"/> all of them
/// (<see cref="Lane.ContainerText"/>), null for the days kept before a lane had several.
/// </summary>
public sealed record LaneRow(
    string VendorCode, double LclBase, double LclPerTon, double ContainerPrice, long ContainerKg, long ContainerLitres, double Domestic, DateOnly CalcDate,
    double? StoragePerM3Week = null, double? CapitalPerYear = null, long? MaxEarlyWeeks = null, long? MaxWait = null, long? Sailings = null,
    string? ContainerTypes = null)
{
    public Lane ToLane() => string.IsNullOrEmpty(ContainerTypes)
        ? new(LclBase, LclPerTon, ContainerPrice, ContainerKg, ContainerLitres, Domestic)
        : new(LclBase, LclPerTon, Lane.ContainersOf(ContainerTypes), Domestic);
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
    string Id, string VendorCode, string? PONUM, string? POLINE, string ITEMNUM, string Warehouse, double Quantity, double Kg, double Litres, double Value, DateOnly ReadyDate,
    int Ready, int? InTime, int? Planned, string State);

/// <summary>What sails in a week, and what it costs.</summary>
/// <param name="LclKg">The revenue kilograms by LCL: all of them without a container, else what the containers do not hold.</param>
/// <param name="Fill">The fuller of weight and volume, as a share of its containers; of the lane's cheapest container where all goes LCL.</param>
/// <param name="Mix">The containers by type, such as "1 x 40HQ, 1 x 20GP"; empty where all goes LCL.</param>
/// <param name="HoldsKg">What its containers hold, kilograms; <paramref name="HoldsLitres"/> litres.</param>
public sealed record Sailing(int Week, DateOnly Start, int Containers, long Kg, long Litres, long LclKg, double Freight, double Fill, string Mix = "", long HoldsKg = 0, long HoldsLitres = 0);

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
            $"{o.PONUM}|{o.POLINE}", o.VendorCode, o.PONUM, o.POLINE, o.ITEMNUM, o.Warehouse, o.Quantity, o.Kg, o.Litres ?? 0, o.Value, o.ReadyDate,
            Math.Max(Consolidation.WeekOf(o.ReadyDate, asOf), 0), (int?)o.InTimeWeek, (int?)o.ShipWeek, o.State)),
        .. lines.Select(l =>
        {
            int ready = (int)(l.ShipWeek - l.OrderWeek);
            return new LoadLine(
                $"new|{l.ITEMNUM}|{l.Warehouse}|{l.DueWeek}", l.VendorCode, null, null, l.ITEMNUM, l.Warehouse, l.OrderQty, l.Kg, l.Litres, l.Value,
                Monday(asOf, ready), ready, (int)l.DueWeek + ready, (int)l.ShipWeek, l.Plan);
        }),
    ];

    /// <summary>
    /// The cargo with what planners decided of the lines to be ordered now: each item's quantity decided, taken from its
    /// lines in the order they are due and the rest put on the first; a line left with none is not cargo.
    /// </summary>
    public static List<LoadLine> Decided(IReadOnlyList<LoadLine> lines, IReadOnlyDictionary<(string Item, string Warehouse, string Vendor), long> decided)
    {
        Dictionary<string, double> quantities = [];
        foreach (var item in lines.Where(l => l.PONUM == null && l.Planned == l.Ready).GroupBy(l => (l.ITEMNUM, l.Warehouse, l.VendorCode)))
        {
            if (!decided.TryGetValue(item.Key, out long quantity)) continue;
            List<LoadLine> due = [.. item.OrderBy(l => l.InTime)];
            double left = quantity; // a sequence: each line takes of what those before it left
            foreach (LoadLine l in due) left -= quantities[l.Id] = Math.Min(l.Quantity, left);
            quantities[due[0].Id] += left;
        }
        return
        [
            .. from l in lines
               let q = quantities.GetValueOrDefault(l.Id, l.Quantity)
               where q > 0
               let share = q / l.Quantity
               select share == 1 ? l : l with { Quantity = q, Kg = l.Kg * share, Litres = l.Litres * share, Value = l.Value * share },
        ];
    }

    /// <summary>
    /// Plans a vendor's sailings again for the cargo as it is now, as the consolidation plans them: the lines
    /// <paramref name="keep"/> names stay in their week, those in no sailing stay out, the rest sail where freight and
    /// holding are least.
    /// </summary>
    /// <param name="week">The week each line sails now; null: in none.</param>
    /// <returns>The week of each line that sails, by its id; those they are in already where no plan found is cheaper.</returns>
    public static Dictionary<string, int> Replan(IReadOnlyList<LoadLine> lines, Func<LoadLine, int?> week, Func<LoadLine, bool> keep, LaneRow lane)
    {
        if (lane is not { StoragePerM3Week: double storage, CapitalPerYear: double capital, MaxEarlyWeeks: long early, MaxWait: long wait, Sailings: long planned })
            throw new InvalidOperationException("The plan has no sailing rules. Run the plan again.");
        List<LoadLine> sailing = [.. lines.Where(l => week(l) != null)];
        if (sailing.Count == 0) return [];
        int[] now = [.. sailing.Select(l => week(l)!.Value)];
        int horizon = Math.Max((int)planned, now.Max() + 1);
        List<CargoLine> cargo =
        [
            .. sailing.Select((l, i) =>
            {
                if (keep(l)) return new CargoLine(l.Id, l.Kg, l.Litres, l.Value, now[i], now[i], Ordered: true);
                int last = l.PONUM == null ? l.InTime ?? l.Ready : Math.Max(Math.Min(l.Ready + (int)wait, l.InTime ?? int.MaxValue), l.Ready);
                return new CargoLine(l.Id, l.Kg, l.Litres, l.Value, last, l.Ready, Ordered: l.PONUM != null);
            }),
        ];
        Holding holding = new(storage, capital, (int)early);
        LotPlan found = LotSizing.SolveByDue(cargo, horizon, lane.ToLane(), holding, seconds: 10), asIs = LotSizing.Plan(cargo, now, horizon, lane.ToLane(), holding, false);
        int[] weeks = found.Cost < asIs.Cost ? found.LineWeeks : now;
        return sailing.Select((l, i) => (l.Id, Week: weeks[i])).ToDictionary(x => x.Id, x => x.Week);
    }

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
           let holdsKg = split.Containers > 0 ? split.Kg : lane.Container.Kg
           let holdsLitres = split.Containers > 0 ? split.Litres : lane.Container.Litres
           select new Sailing(
               g.Key, Monday(asOf, g.Key), split.Containers, kg, litres, split.Revenue, LotSizing.WeekCost(lane, kg, litres) / 100.0,
               Math.Max((double)kg / holdsKg, (double)litres / holdsLitres), split.Mix, split.Kg, split.Litres),
    ];
}
