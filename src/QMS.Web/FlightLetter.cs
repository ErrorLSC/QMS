using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using static System.FormattableString;

namespace QMS.Web;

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

/// <summary>The e-mail that asks an approver for a flight: what, why, and what it costs. The planner reads it over, edits it and sends it themselves.</summary>
public static class FlightLetter
{
    public static string Subject(BlockedFlight f, long quantity) => Invariant($"Approval to fly {quantity} x {f.ITEMNUM} {f.ITEMDESC}");

    public static string Body(BlockedFlight f, long quantity, Waiting waiting, string to, string from)
    {
        List<string> lines =
        [
            $"Dear {to},", "",
            Invariant($"As a rule {f.ITEMNUM} ({f.ITEMDESC}) does not go by air. May I have your approval to fly {quantity} from vendor {f.VendorCode} by {f.TransportMode.ToLowerInvariant()}?"), "",
        ];
        if (waiting.Pegs.Count > 0)
        {
            lines.Add(Invariant($"Without it {waiting.Pieces:0.#} pieces wait {(waiting.Until is DateOnly until ? $"until {until:yyyy-MM-dd}" : "with nothing on its way for all of them")}:"));
            lines.AddRange(waiting.Pegs.Take(8).Select(p => Invariant($"- {Who(p)}: {p.Quantity:0.#}, wanted {p.NeedDate:yyyy-MM-dd}, {(p.SupplyKind == "" ? "nothing on its way" : $"there {p.AvailableDate:yyyy-MM-dd} ({p.DaysLate} days late)")}")));
            if (waiting.Pegs.Count > 8) lines.Add(Invariant($"- and {waiting.Pegs.Count - 8} more"));
        }
        lines.Add(Invariant($"Flown, the {quantity} are here about {f.ArrivalDate:yyyy-MM-dd}{(waiting.Helped > 0 && waiting.Helped < waiting.Pieces ? $", sooner for {waiting.Helped:0.#} of the pieces that wait" : waiting.Helped == 0 ? ", no sooner than what is on its way" : "")}."));
        if (f.SeaQtyLess > 0) lines.Add(Invariant($"We would then order {f.SeaQtyLess} fewer by sea."));
        lines.AddRange(
        [
            "",
            Invariant($"Weight: {f.UnitKg:0.0} kg a piece, {f.UnitKg * quantity:0} kg together, packed. The length is not in our data: please judge by the description."),
            Invariant($"Amount: {(f.Freight == null ? "at least " : "")}{f.Amount(quantity):#,0} yen, the goods {quantity * f.UnitCost:#,0} at standard cost and the air freight {(f.Freight == null ? "not known to us, to be added" : Invariant($"about {f.Freight:#,0}"))}."),
            "", "Best regards,", from,
        ]);
        return string.Join("\n", lines);
    }

    public static string Subject(IReadOnlyList<FlightCase> flights) => flights.Count == 1 ? Subject(flights[0].Row.Flight, flights[0].Row.Flight.OrderQty)
        : Invariant($"Approval to fly {flights.Count} items that as a rule do not");

    /// <summary>One letter for several flights, at the quantities planned: by vendor, a line each, and what they come to.</summary>
    public static string Body(IReadOnlyList<FlightCase> flights, string to, string from)
    {
        if (flights.Count == 1) return Body(flights[0].Row.Flight, flights[0].Row.Flight.OrderQty, flights[0].Waiting, to, from);
        List<string> lines = [$"Dear {to},", "", Invariant($"As a rule these goods do not go by air. May I have your approval to fly them? The pieces that wait are customer orders and forecast met late without it."), ""];
        foreach (var vendor in flights.GroupBy(c => (c.Row.Flight.VendorCode, c.Row.Flight.TransportMode)))
        {
            lines.Add(Invariant($"From vendor {vendor.Key.VendorCode} by {vendor.Key.TransportMode.ToLowerInvariant()}:"));
            foreach (FlightCase c in vendor)
            {
                BlockedFlight f = c.Row.Flight;
                string waits = c.Waiting.Helped == 0 ? "no sooner than what is on its way"
                    : Invariant($"sooner for {c.Waiting.Helped:0.#}, else {(c.Waiting.Until is DateOnly until ? $"{until:yyyy-MM-dd}" : "not on its way yet")}");
                lines.Add(Invariant($"- {f.ITEMNUM} {f.ITEMDESC}, warehouse {f.Warehouse}: {f.OrderQty} pcs, {f.UnitKg * f.OrderQty:0} kg, {(f.Freight == null ? "at least " : "")}{f.Amount(f.OrderQty):#,0} yen, here {f.ArrivalDate:yyyy-MM-dd} ({waits})"));
            }
            lines.Add("");
        }
        bool known = flights.All(c => c.Row.Flight.Freight != null);
        lines.AddRange(
        [
            Invariant($"Together: {flights.Sum(c => c.Row.Flight.UnitKg * c.Row.Flight.OrderQty):#,0} kg packed, {(known ? "" : "at least ")}{Together(flights):#,0} yen, goods at standard cost and air freight{(known ? "" : " where we know it")}."),
            "The lengths are not in our data: please judge by the descriptions, and say which of them may not go.", "", "Best regards,", from,
        ]);
        return string.Join("\n", lines);
    }

    /// <summary>What the flights come to, at the quantities planned.</summary>
    public static long Together(IEnumerable<FlightCase> flights) => flights.Sum(c => c.Row.Flight.Amount(c.Row.Flight.OrderQty));

    private static string Who(Peg p) => p.DemandKind switch
    {
        Pegging.Order => $"customer order {p.DemandRef.Replace('|', '-')}", Pegging.Allocated => "customer orders past due", _ => $"forecast {p.DemandRef}",
    };
}
