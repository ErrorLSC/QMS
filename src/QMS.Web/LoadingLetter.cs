using System.Globalization;
using QMS.Core.Fcl;

namespace QMS.Web;

/// <summary>The instruction to the vendor for a sailing, as the planner has loaded it: what to load, what to keep, and what to tell us about. The planner edits and sends it themselves.</summary>
public static class LoadingLetter
{
    public static string Subject(Sailing sailing) => Text($"Loading for the week of {sailing.Start:yyyy-MM-dd}");

    /// <param name="lines">All of the vendor's cargo.</param>
    /// <param name="week">The week each line sails as the planner has it; null: in none.</param>
    public static string Body(Sailing sailing, IReadOnlyList<LoadLine> lines, Func<LoadLine, int?> week, IReadOnlyDictionary<string, string?> names, DateOnly monday, string from)
    {
        List<LoadLine> orders = [.. lines.Where(l => l.PONUM != null)];
        List<LoadLine> load = [.. orders.Where(l => week(l) == sailing.Week)], keep = [.. orders.Where(l => week(l) > sailing.Week && l.Ready <= sailing.Week)],
            overdue = [.. orders.Where(l => week(l) == null && l.State == Consolidation.Stuck)];
        string Line(LoadLine l, string more = "") => Text($"- PO {l.PONUM} line {l.POLINE}: {l.ITEMNUM} {names.GetValueOrDefault(l.ITEMNUM)}, {l.Quantity:0.#} pcs, {l.Kg:0} kg{more}");
        List<string> text = ["Hello,", ""];
        if (load.Count > 0)
        {
            text.Add(Text($"Please load for the sailing in the week of {sailing.Start:yyyy-MM-dd}, {(sailing.Boxes == 0 ? "by LCL" : $"in {sailing.Boxes} x 20GP{(sailing.LclKg > 0 ? " and the rest by LCL" : "")}")}:"));
            text.AddRange(load.Select(l => Line(l)));
            text.Add(Text($"Together {load.Sum(l => l.Kg):#,0} kg, packed."));
        }
        else text.Add(Text($"We have nothing on order to load for the week of {sailing.Start:yyyy-MM-dd}."));
        double coming = lines.Where(l => l.PONUM == null && week(l) == sailing.Week).Sum(l => l.Kg);
        if (coming > 0) text.Add(Text($"We expect to order about {coming:#,0} kg more for the same sailing."));
        if (keep.Count > 0)
        {
            text.AddRange(["", "Please keep these for a later one:"]);
            text.AddRange(keep.Select(l => Line(l, Text($", for the week of {monday.AddDays(7 * week(l)!.Value):yyyy-MM-dd}"))));
        }
        if (overdue.Count > 0)
        {
            text.AddRange(["", "These should have been ready long ago. When can they go?"]);
            text.AddRange(overdue.Select(l => Line(l, Text($", expected ready {l.ReadyDate:yyyy-MM-dd}"))));
        }
        text.AddRange(["", "Please tell us what is not ready, and what else is.", "", "Best regards,", from]);
        return string.Join("\n", text);
    }

    private static string Text(FormattableString text) => text.ToString(CultureInfo.InvariantCulture);
}
