using QMS.Core.Demand;

namespace QMS.Core.Decisions;

/// <summary>A flight the rule stops, as it stands, and who waits without it.</summary>
public sealed record FlightCase(FlightRow Row, Waiting Waiting)
{
    /// <summary>Nobody has asked for it yet, and it would help someone who waits.</summary>
    public bool WorthAsking => Row.State == FlightApprovals.Open && Waiting.Helped > 0;
}

/// <summary>Who waits for an item without its flight: pieces asked for and met late or not at all, safety stock aside.</summary>
/// <param name="Helped">Those of them the flight is here for before what is on its way: 0, and it is no sooner than the sea.</param>
/// <param name="Until">When the last of them is met by what is on its way; null where some is met by nothing yet.</param>
public sealed record Waiting(double Pieces, double Helped, DateOnly? Until, IReadOnlyList<Peg> Pegs)
{
    /// <param name="flown">When the flight of <paramref name="quantity"/> pieces is here.</param>
    public static Waiting Of(IEnumerable<Peg> pegs, DateOnly flown, long quantity)
    {
        List<Peg> late = [.. pegs.Where(p => p.DemandKind is Pegging.Order or Pegging.Allocated or Pegging.Forecast && (p.SupplyKind == "" || p.DaysLate > 0)).OrderBy(p => p.NeedDate)];
        return new(late.Sum(p => p.Quantity), Math.Min(late.Where(p => p.SupplyKind == "" || p.AvailableDate > flown).Sum(p => p.Quantity), quantity), late.Any(p => p.SupplyKind == "") ? null : late.Max(p => p.AvailableDate), late);
    }
}
