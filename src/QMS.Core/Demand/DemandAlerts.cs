using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Fcl;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>A customer's order line with who ordered it: <see cref="OrderLine"/>, and <paramref name="Customer"/>.</summary>
public sealed record AskedLine(string ITEMNUM, string Warehouse, DateOnly Ordered, DateOnly Requested, double LQORD, string LORD, string? Customer);

/// <summary>An order line by its number in the order.</summary>
public sealed record NumberedLine(string LORD, string LLINE, DateOnly Ordered);

/// <summary>
/// A row of DEMAND_PULSE: what was ordered in a calendar week (of <paramref name="WeekStart"/>, a Monday) of a business
/// line at a warehouse: order lines, pieces, and their value at standard cost, returns taken off. The as-of's week is to date.
/// </summary>
public sealed record DemandPulse(DateOnly WeekStart, string Warehouse, string Line, long Lines, double Pieces, double Value, DateOnly CalcDate);

/// <summary>
/// A row of DEMAND_ALERTS. Of an item (<see cref="DemandAlerts.Surge"/>, <see cref="DemandAlerts.Drop"/>): the pieces ordered
/// in the last four weeks (<paramref name="Recent"/>), what four weeks were in the year before (<paramref name="Usual"/> the
/// mean, <paramref name="Most"/> and <paramref name="Least"/>), and what the change is worth at standard cost (below 0: a
/// drop). <paramref name="TopCustomer"/> changed the most, by <paramref name="TopShare"/> of it. <paramref name="CoverDays"/>:
/// how long what is available and on order lasts at the recent pace (null: nothing sells). Of the whole history
/// (<see cref="DemandAlerts.DataGap"/>, <see cref="DemandAlerts.HistoryLost"/>, <see cref="DemandAlerts.LinesMissing"/>; no item, and no warehouse where it is all of
/// them): order lines, not pieces.
/// </summary>
public sealed record DemandAlert(
    string Kind, string ITEMNUM, string Warehouse, string? ITEMDESC, string? Line, double Recent, double Usual, double Most, double Least, double ChangeValue,
    string? TopCustomer, double? TopShare, double? LargestLine, double? Available, double? OnOrder, long? LeadDays, double? CoverDays, DateOnly CalcDate);

/// <summary>
/// What changed in the demand before the forecast can know: items ordered far more, or far less, than in any four weeks of
/// the year before; and whether the history itself can be trusted.
/// </summary>
/// <remarks>
/// <para>
/// Counted by the day ordered, the earliest there is, in spans of 28 days back from the as-of: no week is cut. An item is
/// compared with its own spans, up to thirteen, six at least: a surge is above every one of them and twice their mean, two
/// pieces more at least; a drop is below every one and half their mean, which only an item ordered in all of them can be.
/// So neither asks for a distribution, and slow items, with empty spans, cannot drop. The demand of a replaced item is its
/// successor's (<see cref="WeeklyDemand.Of"/>).
/// </para>
/// <para>
/// One item that drops has lost a customer; all that drop at once have most likely lost their data. The order lines of the
/// last fortnight are compared with the median of the thirteen before (<see cref="DataGap"/>: under half), and each past week's
/// with what the plan published last counted in it (<see cref="HistoryLost"/>: under nine tenths together): history does not shrink.
/// Lines lost here and there over the whole history, as an import once lost seven in ten of them, leave neither trace, but
/// orders that jump from line 1 to line 4 (<see cref="LinesMissing"/>: over two fifths of the numbers, of the last four weeks or of all).
/// Orders number their lines 1, 2, 3; a few of them are always cancelled.
/// A fortnight of holidays, the New Year's, gives a gap too.
/// </para>
/// </remarks>
public static class DemandAlerts
{
    public const string Name = "DEMAND_ALERTS", Pulse = "DEMAND_PULSE";

    public static readonly string[] Key = ["Kind", "ITEMNUM", "Warehouse"], PulseKey = ["WeekStart", "Warehouse", "Line"];

    public const string Surge = "Surge", Drop = "Drop", DataGap = "DataGap", HistoryLost = "HistoryLost", LinesMissing = "LinesMissing";

    /// <summary>The days of a span, the spans compared with and the fewest of them; the days of the whole's; the weeks the pulse keeps.</summary>
    public const int Days = 28, Spans = 13, LeastSpans = 6, WholeDays = 14, PulseWeeks = 104;

    /// <summary>Fewer lines a fortnight than this say nothing of a warehouse.</summary>
    private const int LeastLines = 50;

    private const double Nothing = double.MaxValue;

    /// <summary>An item's spans: the last, and the mean, the most and the least of those before.</summary>
    public sealed record Spanned(string ITEMNUM, string Warehouse, double Recent, double Usual, double Most, double Least, int Full);

    /// <summary>The lines, those of a replaced item as its successor's.</summary>
    private static IQueryable<AskedLine> Succeeded(IQueryable<AskedLine> asked, IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, DateOnly asOf) =>
        from l in asked
        where l.Ordered <= asOf
        join s in WeeklyDemand.Successors(lines, replacements, asOf) on new { l.ITEMNUM, l.Warehouse } equals new { ITEMNUM = s.ITEMNUM_PARENT, s.Warehouse } into taken
        from s in taken.DefaultIfEmpty()
        select new AskedLine(s == null ? l.ITEMNUM : s.Successor, l.Warehouse, l.Ordered, l.Requested, l.LQORD, l.LORD, l.Customer);

    /// <summary>The spans of every item ordered within them that has enough of them.</summary>
    public static IQueryable<Spanned> Spread(IQueryable<AskedLine> asked, DateOnly asOf)
    {
        int today = asOf.DayNumber;
        var firsts =
            from l in asked
            group l.Ordered by new { l.ITEMNUM, l.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, First = g.Min() };
        var spans =
            from l in asked
            let span = (today - l.Ordered.DayNumber) / Days
            where span <= Spans
            group l.LQORD by new { l.ITEMNUM, l.Warehouse, Span = span } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, g.Key.Span, Quantity = Math.Max(g.Sum(), 0) };
        var compared =
            from s in spans
            join f in firsts on new { s.ITEMNUM, s.Warehouse } equals new { f.ITEMNUM, f.Warehouse }
            let full = Math.Min(Spans, (today - Days + 1 - f.First.DayNumber) / Days)
            where full >= LeastSpans
            let before = s.Span >= 1 && s.Span <= full
            group new { s.Span, s.Quantity, Before = before ? s.Quantity : 0, Least = before && s.Quantity > 0 ? s.Quantity : Nothing, Filled = before && s.Quantity > 0 ? 1 : 0, Full = full }
                by new { s.ITEMNUM, s.Warehouse } into g
            select new
            {
                g.Key.ITEMNUM, g.Key.Warehouse, Recent = g.Sum(x => x.Span == 0 ? x.Quantity : 0), All = g.Sum(x => x.Before), Most = g.Max(x => x.Before), Least = g.Min(x => x.Least),
                Filled = g.Sum(x => x.Filled), Full = g.Max(x => x.Full),
            };
        return
            from c in compared
            select new Spanned(c.ITEMNUM, c.Warehouse, c.Recent, c.All / c.Full, c.Most, c.Filled < c.Full ? 0 : c.Least, c.Full);
    }

    /// <summary>The spans that are a surge or a drop.</summary>
    public static IQueryable<Spanned> Changed(IQueryable<Spanned> spans) =>
        spans.Where(s => (s.Recent > s.Most && s.Recent >= 2 * s.Usual && s.Recent - s.Usual >= 2) || (s.Recent < s.Least && s.Recent <= s.Usual / 2));

    /// <summary>What was ordered each week, by warehouse and business line.</summary>
    public static IQueryable<DemandPulse> Weeks(IQueryable<AskedLine> asked, IQueryable<ItemDescription> items, IQueryable<ItemCost> costs, DateOnly asOf)
    {
        DateOnly start = WeeklyDemand.MondayOf(asOf).AddDays(-7 * (PulseWeeks - 1));
        return
            from l in asked
            where l.Ordered >= start && l.Ordered <= asOf
            join i in items on l.ITEMNUM equals i.ITEMNUM into described
            from i in described.DefaultIfEmpty()
            join c in costs on l.ITEMNUM equals c.ITEMNUM into costed
            from c in costed.DefaultIfEmpty()
            let week = l.Ordered.AddDays(-(((int)l.Ordered.DayOfWeek + 6) % 7))
            let line = i == null ? "" : i.CXPPLC ?? ""
            let cost = c == null ? 0 : c.ISCST ?? 0
            group new { Ordered = l.LQORD > 0 ? 1L : 0L, l.LQORD, Value = l.LQORD * cost } by new { Week = week, l.Warehouse, Line = line } into g
            orderby g.Key.Week, g.Key.Warehouse, g.Key.Line
            select new DemandPulse(g.Key.Week, g.Key.Warehouse, g.Key.Line, g.Sum(x => x.Ordered), g.Sum(x => x.LQORD), g.Sum(x => x.Value), asOf);
    }

    private sealed record Counted(string Warehouse, int Span, int Lines);

    /// <summary>Whether the last fortnight's order lines fell away, of all warehouses together or else of one.</summary>
    public static IReadOnlyList<DemandAlert> Gaps(IQueryable<AskedLine> asked, DateOnly asOf)
    {
        int today = asOf.DayNumber;
        IQueryable<AskedLine> ordered = asked.Where(l => l.Ordered <= asOf && l.LQORD > 0);
        if (!ordered.Any()) return [];
        int full = Math.Min(Spans, (today - WholeDays + 1 - ordered.Min(l => l.Ordered).DayNumber) / WholeDays);
        if (full < LeastSpans) return [];
        List<Counted> counts = (
            from l in ordered
            let span = (today - l.Ordered.DayNumber) / WholeDays
            where span <= full
            group l by new { l.Warehouse, Span = span } into g
            select new Counted(g.Key.Warehouse, g.Key.Span, g.Count())).ToList();
        DemandAlert? Gap(string warehouse, IEnumerable<Counted> of)
        {
            ILookup<int, int> lines = of.ToLookup(c => c.Span, c => c.Lines);
            double[] before = [.. Enumerable.Range(1, full).Select(s => (double)lines[s].Sum()).Order()];
            double usual = (before[(full - 1) / 2] + before[full / 2]) / 2, now = lines[0].Sum();
            return usual >= LeastLines && now < usual / 2 ? Whole(DataGap, warehouse, now, usual, before[^1], before[0], asOf) : null;
        }
        return Gap("", counts) is DemandAlert all ? [all] : [.. counts.GroupBy(c => c.Warehouse).OrderBy(g => g.Key, StringComparer.Ordinal).Select(g => Gap(g.Key, g)).OfType<DemandAlert>()];
    }

    /// <summary>Whether the weeks over at the plan before hold fewer order lines now than it counted in them.</summary>
    public static IReadOnlyList<DemandAlert> Lost(IReadOnlyList<DemandPulse> now, IReadOnlyList<DemandPulse> before, DateOnly asOf)
    {
        if (before.Count == 0 || now.Count == 0) return [];
        // The week the plan before was made in was not over; the oldest have left the table since.
        (DateOnly first, DateOnly last) = (now.Min(p => p.WeekStart), before.Max(p => p.WeekStart));
        long Lines(IEnumerable<DemandPulse> pulses) => pulses.Where(p => p.WeekStart >= first && p.WeekStart < last).Sum(p => p.Lines);
        (long left, long were) = (Lines(now), Lines(before));
        return were >= LeastLines && left < 0.9 * were ? [Whole(HistoryLost, "", left, were, were, were, asOf)] : [];
    }

    /// <summary>A doubt in words.</summary>
    public static string Say(DemandAlert doubt) => doubt.Kind switch
    {
        HistoryLost => FormattableString.Invariant($"Order history is missing: {doubt.Recent:#,0} order lines in the weeks where the plan published last counted {doubt.Usual:#,0}."),
        LinesMissing => FormattableString.Invariant($"Order lines are missing: the orders number {doubt.Usual:#,0} lines and {doubt.Recent:#,0} are here."),
        _ => FormattableString.Invariant($"{(doubt.Warehouse == "" ? "All warehouses" : $"Warehouse {doubt.Warehouse}")}: {doubt.Recent:#,0} order lines in the last two weeks, where {doubt.Usual:#,0} are usual. Holidays do this too; else the import lost orders."),
    };

    private sealed record Numbers(bool Recent, long Last, long There);

    /// <summary>The orders up to <paramref name="asOf"/>, recent or not: their last lines' numbers and their lines, together.</summary>
    private static IQueryable<Numbers> Orders(IQueryable<NumberedLine> lines, DateOnly asOf)
    {
        DateOnly since = asOf.AddDays(-Days);
        var orders =
            from l in lines
            where l.Ordered <= asOf && System.Text.RegularExpressions.Regex.IsMatch(l.LLINE, "^[0-9]{1,6}$")
            group new { Number = long.Parse(l.LLINE), l.Ordered } by l.LORD into g
            select new { Last = g.Max(x => x.Number), There = g.LongCount(), First = g.Min(x => x.Ordered) };
        return
            from o in orders
            let recent = o.First > since
            group o by recent into g
            select new Numbers(g.Key, g.Sum(o => o.Last), g.Sum(o => o.There));
    }

    /// <summary>Whether the orders lack lines that their numbers say there are, in the last four weeks or in all.</summary>
    public static IReadOnlyList<DemandAlert> Missing(IQueryable<NumberedLine> lines, DateOnly asOf)
    {
        List<Numbers> orders = Orders(lines, asOf).ToList();
        foreach (Numbers[] of in new Numbers[][] { [.. orders], [.. orders.Where(o => o.Recent)] })
        {
            (long there, long last) = (of.Sum(o => o.There), of.Sum(o => o.Last));
            if (last >= LeastLines && there < 0.6 * last) return [Whole(LinesMissing, "", there, last, last, last, asOf)];
        }
        return [];
    }

    private static DemandAlert Whole(string kind, string warehouse, double now, double usual, double most, double least, DateOnly asOf) =>
        new(kind, "", warehouse, null, null, now, usual, most, least, 0, null, null, null, null, null, null, null, asOf);

    private sealed record Held(string ITEMNUM, string Warehouse, double Available, double OnOrder);

    private sealed record Mastered(string ITEMNUM, string? IDESC, string? CXPPLC);

    /// <summary>The items that surge or drop, the most money first.</summary>
    /// <param name="leads">The items with the lead time of the route each is planned by.</param>
    public static IReadOnlyList<DemandAlert> Of(
        IQueryable<AskedLine> asked, IQueryable<ItemDescription> items, IQueryable<ItemCost> costs, IQueryable<Stock> stock, IQueryable<WarehouseItem> leads, DateOnly asOf)
    {
        List<Spanned> changed = Changed(Spread(asked, asOf)).ToList();
        if (changed.Count == 0) return [];
        // A few hundred at most: the rest is read of them alone.
        string[] numbers = [.. changed.Select(c => c.ITEMNUM).Distinct()];
        Dictionary<string, Mastered> names = items.Where(i => numbers.Contains(i.ITEMNUM)).Select(i => new Mastered(i.ITEMNUM, i.IDESC, i.CXPPLC)).ToList().DistinctBy(i => i.ITEMNUM).ToDictionary(i => i.ITEMNUM);
        Dictionary<string, double> cost = costs.Where(c => numbers.Contains(c.ITEMNUM)).ToList().DistinctBy(c => c.ITEMNUM).ToDictionary(c => c.ITEMNUM, c => c.ISCST ?? 0);
        Dictionary<(string, string), Held> held = (
            from s in stock
            where numbers.Contains(s.ITEMNUM)
            group s by new { s.ITEMNUM, s.Warehouse } into g
            select new Held(g.Key.ITEMNUM, g.Key.Warehouse, g.Sum(s => s.AVAIL ?? 0), g.Sum(s => s.IONOD ?? 0))).ToList().ToDictionary(s => (s.ITEMNUM, s.Warehouse));
        Dictionary<(string, string), long?> days = leads.Where(l => numbers.Contains(l.ITEMNUM)).ToList().DistinctBy(l => (l.ITEMNUM, l.Warehouse)).ToDictionary(l => (l.ITEMNUM, l.Warehouse), l => l.WLEAD);
        DateOnly since = asOf.AddDays(-Days * (Spans + 1));
        ILookup<(string, string), AskedLine> lines = asked.Where(l => numbers.Contains(l.ITEMNUM) && l.Ordered > since).ToList().ToLookup(l => (l.ITEMNUM, l.Warehouse));

        return [.. changed.Select(c =>
        {
            bool more = c.Recent > c.Usual;
            AskedLine[] own = [.. lines[(c.ITEMNUM, c.Warehouse)]];
            int Span(AskedLine l) => (asOf.DayNumber - l.Ordered.DayNumber) / Days;
            // Who changed the most, against a span of theirs before.
            var top = own.Where(l => Span(l) <= c.Full).GroupBy(l => l.Customer)
                .Select(g => (Customer: g.Key, Change: g.Where(l => Span(l) == 0).Sum(l => l.LQORD) - g.Where(l => Span(l) > 0).Sum(l => l.LQORD) / c.Full))
                .OrderByDescending(x => more ? x.Change : -x.Change).ThenBy(x => x.Customer, StringComparer.Ordinal).First();
            Held? there = held.GetValueOrDefault((c.ITEMNUM, c.Warehouse));
            (double available, double onOrder) = (there?.Available ?? 0, there?.OnOrder ?? 0);
            Mastered? named = names.GetValueOrDefault(c.ITEMNUM);
            return new DemandAlert(
                more ? Surge : Drop, c.ITEMNUM, c.Warehouse, named?.IDESC, named?.CXPPLC, c.Recent, c.Usual, c.Most, c.Least, (c.Recent - c.Usual) * cost.GetValueOrDefault(c.ITEMNUM),
                top.Customer, top.Change / (c.Recent - c.Usual), own.Where(l => Span(l) == 0).Select(l => l.LQORD).DefaultIfEmpty().Max(), available, onOrder,
                days.GetValueOrDefault((c.ITEMNUM, c.Warehouse)), c.Recent > 0 ? Math.Max(available + onOrder, 0) / (c.Recent / Days) : null, asOf);
        }).OrderByDescending(a => Math.Abs(a.ChangeValue)).ThenBy(a => a.ITEMNUM, StringComparer.Ordinal).ThenBy(a => a.Warehouse, StringComparer.Ordinal)];
    }

    /// <summary>The order lines the alerts are made of (<see cref="Sources.Asked"/>), a replaced item's as its successor's.</summary>
    public static IQueryable<AskedLine> Lines(Sources source, DateOnly asOf) => Succeeded(source.Asked(), source.Lines(), source.Replacements(), asOf);

    /// <summary>What is in doubt of the order history as the store has it: lines missing, weeks shrunk, a gap of late. None where it is whole.</summary>
    public static IReadOnlyList<DemandAlert> Doubts(ITableStore store, DateOnly asOf)
    {
        using Sources source = new(store);
        using DataFrame kept = Lines(source, asOf).ToDataFrame();
        IQueryable<AskedLine> asked = kept.AsQueryable<AskedLine>();
        return Doubts(store, source, asked, Weeks(asked, source.Descriptions(), source.Costs(), asOf).ToList(), asOf);
    }

    private static IReadOnlyList<DemandAlert> Doubts(ITableStore store, Sources source, IQueryable<AskedLine> asked, IReadOnlyList<DemandPulse> weeks, DateOnly asOf)
    {
        // The plan published last, of this day too: an import that lost orders is often the day's second.
        using DataFrame? earlier = store.Published(Pulse);
        return [.. Lost(weeks, earlier?.AsQueryable<DemandPulse>().ToList() ?? [], asOf), .. Missing(source.Numbered(), asOf), .. Gaps(asked, asOf)];
    }

    /// <summary>Counts the weeks and finds the alerts as of <paramref name="asOf"/>, in place of the tables' rows.</summary>
    /// <param name="cargo">Which goods may never fly: their lead time is the sea's.</param>
    public static (TableReplacement Pulse, TableReplacement Alerts) Update(ITableStore store, DateOnly asOf, CargoRules? cargo = null)
    {
        (TableReplacement, TableReplacement) replaced = default;
        store.Step(() =>
        {
            using Sources source = new(store);
            using DataFrame kept = Lines(source, asOf).ToDataFrame();
            IQueryable<AskedLine> asked = kept.AsQueryable<AskedLine>();
            using DataFrame weeks = Weeks(asked, source.Descriptions(), source.Costs(), asOf).ToDataFrame();
            using DataFrame alerts = DataFrame.From<DemandAlert>(
            [
                .. Doubts(store, source, asked, weeks.AsQueryable<DemandPulse>().ToList(), asOf),
                .. Of(asked, source.Descriptions(), source.Costs(), source.Stock(), SafetyTable.PlannedItems(source, cargo), asOf),
            ]);
            replaced = (store.Replace(Pulse, weeks, new(PulseKey)), store.Replace(Name, alerts, new(Key)));
        });
        return replaced;
    }
}
