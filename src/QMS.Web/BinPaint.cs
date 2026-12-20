using QMS.Web.Components;
using static QMS.Web.BinWords;

namespace QMS.Web;

/// <summary>What the bins are looked at for.</summary>
public static class BinViews
{
    public const string Stock = "stock", Picks = "picks", Lines = "lines", Together = "together", Moves = "moves", Places = "places", Room = "room", Ahead = "ahead";

    public static readonly IReadOnlyList<(string View, string Name)> All =
    [
        (Stock, "Stock value"), (Picks, "Picks"), (Room, "Utilization"), (Ahead, "Weekly projection"), (Lines, "Business lines"), (Together, "Ordered together"),
        (Moves, "Relocation"), (Places, "Unassigned items"),
    ];
}

/// <summary>The colour of each place, what it says when pointed at, and what the colours mean, for one of <see cref="BinViews"/>.</summary>
/// <param name="Weeks">For the weeks; null while they are worked out.</param>
/// <param name="Moved">The weeks by what moves, not by how full.</param>
/// <param name="Line">The business line chosen, lit in the places <paramref name="Lit"/>.</param>
/// <param name="LightUp">The places with light goods above the first level.</param>
public sealed record BinPaint(BinScene Scene, string View, BinWeeks? Weeks, int Step, bool Moved, string? Line, IReadOnlyCollection<int> Lit, IReadOnlySet<int> LightUp)
{
    /// <summary>The numbers of the first colour of the business lines and of what moves, and of a bin fuller than it can be, as bins.js has them.</summary>
    private const int LineColours = 10, FlowColours = 14, TooFull = 11;

    private static readonly double[] Fullness = [0.1, 0.25, 0.5, 0.8];

    private static readonly string[] FullnessNames = ["Empty", "Up to 10%", "Up to 25%", "Up to 50%", "Up to 80%", "Over 80%"];

    private static int Level(double value, params double[] steps) => value <= 0 ? 0 : 1 + steps.Count(s => value > s);

    /// <summary>The colour's variable in the stylesheet, and what it means.</summary>
    public IEnumerable<(string Colour, string Means)> Scale => View switch
    {
        BinViews.Lines =>
        [
            ("bin-0", "No stock"), .. Scene.Lines.Take(BinScene.Told).Select((l, i) => ($"line-{i + 1}", Called(l.Name))),
            .. Scene.Lines.Count > BinScene.Told ? [($"line-{BinScene.Told + 1}", "Other lines")] : Array.Empty<(string, string)>(),
        ],
        BinViews.Room => Bins(FullnessNames),
        BinViews.Ahead when Moved => [("bin-0", "No movement"), .. WeekBars.Kinds.Select((k, i) => ($"flow-{i + 1}", k))],
        BinViews.Ahead => [.. Bins(FullnessNames), ("line-2", "Over capacity")],
        BinViews.Places => [("bin-0", "Occupied"), ("bin-2", "Empty")],
        BinViews.Moves => [("bin-3", "Light items above floor level"), ("bin-0", "Other")],
        BinViews.Stock => Bins("None", "Up to ¥50 k", "Up to ¥200 k", "Up to ¥500 k", "Up to ¥1 M", "Over ¥1 M"),
        BinViews.Picks => Bins("None", "1 to 4", "5 to 14", "15 to 29", "30 to 99", "100 or more"),
        _ => Bins("Not in a group", "In a group"),
    };

    private static IEnumerable<(string, string)> Bins(params string[] steps) => steps.Select((s, i) => ($"bin-{i}", s));

    public int Colour(int p) => View switch
    {
        BinViews.Stock => Level(Scene.StockAt[p].Sum(s => s.STOCKVAL), 50e3, 200e3, 500e3, 1e6),
        BinViews.Picks => Level(Scene.HomeAt[p].Sum(i => i.Picks), 4, 14, 29, 99),
        BinViews.Lines => Scene.Here(p) is [string most, ..] ? LineColours + Scene.Slot(Line != null && Lit.Contains(p) ? Line : most) : 0,
        BinViews.Room => Scene.StockAt[p].Any() ? Level(Math.Max(Scene.Full(p), 1e-9), Fullness) : 0,
        BinViews.Ahead when Weeks == null => 0,
        BinViews.Ahead when Moved => Weeks.MovedAt[Step].TryGetValue(p, out double[]? m) ? FlowColours + Array.IndexOf(m, m.Max()) : 0,
        BinViews.Ahead => !HasGoods(Weeks, p) ? 0 : Weeks.FullAt[Step][p] > 1 + 1e-6 ? TooFull : Level(Math.Max(Weeks.FullAt[Step][p], 1e-9), Fullness),
        BinViews.Places => Scene.StockAt[p].Any() || Scene.HomeAt[p].Any() ? 0 : 2,
        BinViews.Moves => LightUp.Contains(p) ? 3 : 0,
        _ => Scene.HomeAt[p].Any(i => i.Group != null) ? 1 : 0,
    };

    /// <summary>Whether anything lies in a place at the step shown.</summary>
    private bool HasGoods(BinWeeks weeks, int p) => weeks.LotsAt[p].Any(l => l.Pieces[Step] > 1e-9);

    public string Label(int p)
    {
        IReadOnlyList<string> bins = Scene.Places[p].Bins;
        return (bins.Count == 1 ? bins[0] : $"{bins[0]} and {bins.Count - 1} more") + ": " + View switch
        {
            BinViews.Stock => Scene.StockAt[p].Any() ? $"{ItemsIn(p)}, {Yen(Scene.StockAt[p].Sum(s => s.STOCKVAL))}" : "empty",
            BinViews.Picks => $"{Scene.HomeAt[p].Sum(i => i.Picks)} picks of {Scene.HomeAt[p].Count()} items",
            BinViews.Lines => string.Join(", ", Scene.Here(p).Select(l => $"{Called(l)} {Yen(Scene.StockAt[p].Where(s => (s.Line ?? "") == l).Sum(s => s.STOCKVAL))}").DefaultIfEmpty("empty")),
            BinViews.Room => Scene.StockAt[p].Any() ? $"{Percent(Scene.Full(p))} of {Freight.Cubic(Scene.Room(p))}" : "empty",
            BinViews.Ahead when Moved => Weeks != null && Weeks.MovedAt[Step].TryGetValue(p, out double[]? m)
                ? string.Join("; ", WeekBars.Kinds.Zip(m).Where(k => k.Second > 0).Select(k => $"{k.First} {(k.Second < 1 ? "less than 1 l" : Freight.Cubic(k.Second))}")) : "no movement",
            BinViews.Ahead => Weeks == null ? "" : !HasGoods(Weeks, p) ? "empty"
                : $"{(bins.Count > 1 ? "highest " : "")}{Percent(Weeks.FullAt[Step][p])} utilized, {Percent(Weeks.FullAt[Weeks.Plan.Now][p])} today",
            BinViews.Moves or BinViews.Places => Scene.StockAt[p].Any() ? ItemsIn(p) : "empty",
            _ => string.Join(", ", Scene.HomeAt[p].Where(i => i.Group != null).Select(i => $"group {i.Group + 1}").Distinct().DefaultIfEmpty("no group")),
        };
    }

    private string ItemsIn(int p) => $"{Scene.StockAt[p].Select(s => s.ITEMNUM).Distinct().Count()} items";
}
