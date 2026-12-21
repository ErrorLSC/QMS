using QMS.Core.Fcl;

namespace QMS.Core.Network;

/// <summary>
/// A line of the trucks to a warehouse as a planner tries them: a transfer to be ordered (<paramref name="PONUM"/> null), due
/// in <paramref name="Due"/>, or a transfer order placed, due now or in the week agreed. <paramref name="Planned"/>: the week
/// the plan has it leave; null where it has none (held, or past the weeks trucks are planned for). <paramref name="Source"/>:
/// which of the lane's sources sends it (<see cref="TransferLane.Sources"/>).
/// </summary>
public sealed record TruckLine(
    string Id, string ITEMNUM, string FromWarehouse, string? PONUM, string? POLINE, double Quantity, double Kg, double Litres, double Value, int Due, int? Planned,
    bool Long, double? LengthM, int Source, string State);

/// <summary>
/// What the trucks to warehouse <paramref name="To"/> are loaded by, as the plan took it: its sources, the trucks and each
/// source's parcels of the plan's freight tariffs, holding, and the weeks trucks are planned for.
/// </summary>
public sealed record TransferLane(string To, IReadOnlyList<SupplyLane> Sources, IReadOnlyList<TruckType> Trucks, IReadOnlyList<ParcelRate> Parcels, Holding Holding, int Weeks);

/// <summary>A week's trucks to a warehouse as tried: the trucks, what goes, the freight, and how full the trucks are (null without trucks).</summary>
public sealed record TriedWeek(int Week, IReadOnlyList<TruckType> Trucks, double Kg, double Litres, double Freight, double? Fill)
{
    /// <summary>The trucks by name, the largest first: "10 t + 2 × 4 t".</summary>
    public string Named => string.Join(" + ", Trucks.GroupBy(t => t).OrderByDescending(g => g.Key.Kg).Select(g => g.Count() == 1 ? g.Key.Name : $"{g.Count()} × {g.Key.Name}"));
}

/// <summary>What the lines cost as tried: each week's trucks and parcels, the freight and the holding, and which lines a truck takes.</summary>
public sealed record TriedTrucks(IReadOnlyList<TriedWeek> Weeks, double Freight, double Holding, IReadOnlyDictionary<string, bool> OnTruck)
{
    public double Cost => Freight + Holding;
}

/// <summary>
/// The trucks to a warehouse loaded otherwise than planned: each line in a week a planner chose, costed as the plan costs it
/// (<see cref="TruckPlans"/>, a week's trucks and parcels the cheapest for what leaves in it), and planned again around what
/// the planner fixed.
/// </summary>
public static class TransferLoading
{
    /// <summary>A trial is costed again on each change, and planned again at a click: the solver's work for either (<see cref="TruckPlans.Work"/>), a few seconds.</summary>
    public const double LoadWork = 5, ReplanWork = 10;

    /// <summary>The lines in the weeks <paramref name="week"/> says (null: in none), each week loaded at least cost; holding counted from each line's due week.</summary>
    public static TriedTrucks Load(TransferLane lane, IReadOnlyList<TruckLine> lines, Func<TruckLine, int?> week)
    {
        List<(TruckLine Line, int Week)> going = [.. lines.Where(l => week(l) is int w && w < lane.Weeks).Select(l => (l, week(l)!.Value))];
        if (going.Count == 0) return new([], 0, 0, new Dictionary<string, bool>());
        // Each line held to its week: the solver only chooses trucks and parcels.
        TruckPlan plan = TruckPlans.Solve(
            [.. going.Select(g => new TruckCargo(g.Line.Kg, g.Line.Litres, g.Line.Value, g.Week, g.Line.Source, g.Line.Long, g.Line.LengthM, g.Week))],
            lane.Weeks, lane.Parcels, lane.Trucks, lane.Holding, LoadWork);
        Dictionary<string, bool> onTruck = going.Select((g, i) => (g.Line.Id, plan.Lines[i].OnTruck)).ToDictionary(x => x.Id, x => x.OnTruck);
        List<TriedWeek> weeks =
        [
            .. plan.Weeks.Select(w =>
            {
                var on = going.Where(g => g.Week == w.Week && onTruck[g.Line.Id]).Select(g => g.Line).ToList();
                double kg = w.Trucks.Sum(t => t.Kg), litres = w.Trucks.Sum(t => t.Litres);
                return new TriedWeek(w.Week, w.Trucks, w.Kg, w.Litres, w.Freight, w.Trucks.Count == 0 ? null : Math.Max(on.Sum(l => l.Kg) / kg, on.Sum(l => l.Litres) / litres));
            }),
        ];
        double holding = going.Sum(g => lane.Holding.PerWeek(g.Line.Litres, g.Line.Value) * Math.Max(g.Line.Due - g.Week, 0));
        return new(weeks, plan.Freight, holding, onTruck);
    }

    /// <summary>
    /// The cheapest weeks for the lines as they are: those <paramref name="keep"/> names stay in their week, those in none stay
    /// out, the rest leave in the week they are due or up to <see cref="Transfers.MostEarly"/> earlier, a transfer order
    /// placed now. Where nothing found is cheaper, the weeks they are in.
    /// </summary>
    public static Dictionary<string, int> Replan(TransferLane lane, IReadOnlyList<TruckLine> lines, Func<TruckLine, int?> week, Func<TruckLine, bool> keep)
    {
        List<TruckLine> going = [.. lines.Where(l => week(l) is int w && w < lane.Weeks)];
        if (going.Count == 0) return [];
        TruckCargo Cargo(TruckLine l)
        {
            int at = week(l)!.Value;
            if (keep(l)) return new(l.Kg, l.Litres, l.Value, at, l.Source, l.Long, l.LengthM, at);
            int due = l.PONUM == null ? l.Due : 0;
            return new(l.Kg, l.Litres, l.Value, due, l.Source, l.Long, l.LengthM, l.PONUM == null ? 0 : due);
        }
        List<TruckCargo> cargo = [.. going.Select(Cargo)];
        TruckPlan found = TruckPlans.Solve(cargo, lane.Weeks, lane.Parcels, lane.Trucks, lane.Holding with { MaxEarlyWeeks = Transfers.MostEarly }, ReplanWork);
        Dictionary<string, int> weeks = going.Select((l, i) => (l.Id, found.Lines[i].Week)).ToDictionary(x => x.Id, x => x.Week);
        TriedTrucks now = Load(lane, lines, week), then = Load(lane, lines, l => weeks.TryGetValue(l.Id, out int w) ? w : week(l));
        return then.Cost < now.Cost - 0.5 ? weeks : going.ToDictionary(l => l.Id, l => week(l)!.Value);
    }
}
