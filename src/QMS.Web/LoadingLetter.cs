using QMS.Core.Fcl;
using static System.FormattableString;

namespace QMS.Web;

/// <summary>The instruction to the vendor for a sailing, as the planner has loaded it: what to load, what to keep, and what to tell us about. The planner edits and sends it themselves.</summary>
public static class LoadingLetter
{
    public static string Subject(Sailing sailing) => Invariant($"Loading instruction for the week of {sailing.Start:yyyy-MM-dd}");

    /// <param name="lines">All of the vendor's cargo.</param>
    /// <param name="week">The week each line sails as the planner has it; null: in none.</param>
    public static string Body(Sailing sailing, IReadOnlyList<LoadLine> lines, Func<LoadLine, int?> week, IReadOnlyDictionary<string, string?> names, DateOnly monday, string from)
    {
        List<LoadLine> orders = [.. lines.Where(l => l.PONUM != null)];
        List<LoadLine> load = [.. orders.Where(l => week(l) == sailing.Week)], keep = [.. orders.Where(l => week(l) > sailing.Week && l.Ready <= sailing.Week)],
            overdue = [.. orders.Where(l => week(l) == null && l.State == Consolidation.Stuck)];
        string Line(LoadLine l, string more = "") => Invariant($"- PO {l.PONUM} line {l.POLINE}: {l.ITEMNUM} {names.GetValueOrDefault(l.ITEMNUM)}, {l.Quantity:0.#} pcs, {l.Kg:0} kg{more}");
        List<string> text = ["Dear Sir or Madam,", ""];
        if (load.Count > 0)
        {
            text.Add(Invariant($"Please load the following goods for the sailing in the week of {sailing.Start:yyyy-MM-dd}, {(sailing.Containers == 0 ? "by LCL" : $"in {(sailing.Mix is { Length: > 0 } mix ? mix : $"{sailing.Containers} x {ContainerType.Standard}")}{(sailing.LclKg > 0 ? " and the remainder by LCL" : "")}")}:"));
            text.AddRange(load.Select(l => Line(l)));
            text.Add(Invariant($"Total: {load.Sum(l => l.Kg):#,0} kg gross weight."));
        }
        else text.Add(Invariant($"There are currently no goods on order to be loaded for the week of {sailing.Start:yyyy-MM-dd}."));
        double coming = lines.Where(l => l.PONUM == null && week(l) == sailing.Week).Sum(l => l.Kg);
        if (coming > 0) text.Add(Invariant($"We expect to place further orders of approx. {coming:#,0} kg for the same sailing."));
        if (keep.Count > 0)
        {
            text.AddRange(["", "Please hold the following goods for a later sailing:"]);
            text.AddRange(keep.Select(l => Line(l, Invariant($", for the week of {monday.AddDays(7 * week(l)!.Value):yyyy-MM-dd}"))));
        }
        if (overdue.Count > 0)
        {
            text.AddRange(["", "The following goods are long overdue. Please advise when they can be shipped:"]);
            text.AddRange(overdue.Select(l => Line(l, Invariant($", expected ready date {l.ReadyDate:yyyy-MM-dd}"))));
        }
        text.AddRange(["", "Please inform us of any goods that are not ready, and of any additional goods available for shipment.", "", "Best regards,", from]);
        return string.Join("\n", text);
    }
}
