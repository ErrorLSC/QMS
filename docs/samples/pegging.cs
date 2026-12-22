#:package Polars.NET@1.2.1
#:package Polars.NET.Native.linux-x64@1.2.1
#:package Polars.NET.Native.win-x64@1.2.1
#:package Polars.NET.Native.osx-arm64@1.2.1
#:property PublishAot=false

// The sample of docs/pegging.md: which supply meets which demand, in LINQ, run by the Polars engine.
//   dotnet run -c Release docs/samples/pegging.cs             the example of the article, its pegs and its query plan
//   dotnet run -c Release docs/samples/pegging.cs -- 100000   that many invented items: checked against a loop, and timed
using System.Diagnostics;
using Polars.CSharp;
using Polars.CSharp.Linq;

DateOnly friday = new(2026, 7, 17);
if (args is [string count])
{
    Measure(int.Parse(count));
    return;
}

Element[] demand =
[
    new("bit", "order 1", friday.AddDays(5), 4),
    new("bit", "forecast W01", friday.AddDays(3), 6),
    new("bit", "forecast W03", friday.AddDays(17), 5),
];
Element[] supply =
[
    new("bit", "on hand", friday, 7),
    new("bit", "purchase order 9", friday.AddDays(10), 5),
];
IQueryable<Peg> example = Pegging.Match(demand.AsPolarsQueryable(), supply.AsPolarsQueryable());
foreach (Peg p in example.OrderBy(p => p.From).ToList()) Console.WriteLine($"{p.Quantity,3}  {p.Demand,-13} <- {p.Supply ?? "nothing",-17} {(p.DaysLate > 0 ? $"{p.DaysLate} days late" : "")}");
Console.WriteLine();
Console.WriteLine(example.Explain());

// Invented items, ten demands and six supplies each; the loop's pegs and the query's have to be the same.
void Measure(int items)
{
    Random random = new(1);
    Element[] Some(string kind, int each) =>
        [.. from i in Enumerable.Range(0, items) from n in Enumerable.Range(0, each) select new Element($"item {i:D7}", $"{kind} {n}", friday.AddDays(random.Next(180)), random.Next(1, 50))];
    Element[] wanted = Some("demand", 10), there = Some("supply", 6);
    using DataFrame demands = DataFrame.From<Element>(wanted), supplies = DataFrame.From<Element>(there);

    List<double> query = [], loop = [], columns = [];
    long pegs = 0;
    for (int run = 0; run < 6; run++)
    {
        GC.Collect();
        Stopwatch clock = Stopwatch.StartNew();
        using DataFrame found = Pegging.Match(demands.AsQueryable<Element>(), supplies.AsQueryable<Element>()).ToDataFrame();
        double engine = clock.Elapsed.TotalMilliseconds;

        GC.Collect();
        clock.Restart();
        List<Peg> walked = Pegging.Walk(wanted, there);
        double walk = clock.Elapsed.TotalMilliseconds;

        // The loop where the data are columns, as in a lake: rows made of them, and its pegs made columns again.
        GC.Collect();
        clock.Restart();
        using DataFrame written = DataFrame.From<Peg>(Pegging.Walk([.. demands.AsQueryable<Element>().ToList()], [.. supplies.AsQueryable<Element>().ToList()]));
        double through = clock.Elapsed.TotalMilliseconds;

        pegs = walked.Count;
        if (run == 0)
        {
            static IEnumerable<Peg> Sorted(IEnumerable<Peg> rows) => rows.OrderBy(p => p.Item, StringComparer.Ordinal).ThenBy(p => p.From);
            if (!Sorted(found.AsQueryable<Peg>().ToList()).SequenceEqual(Sorted(walked))) throw new InvalidOperationException("The query and the loop do not agree.");
            continue; // the first run warms up
        }
        query.Add(engine);
        loop.Add(walk);
        columns.Add(through);
    }
    static double Median(List<double> times) => times.Order().ElementAt(times.Count / 2);
    Console.WriteLine($"{items:#,0} items, {wanted.Length:#,0} demands, {there.Length:#,0} supplies, {pegs:#,0} pegs: the same by both.");
    Console.WriteLine($"Median of {query.Count} runs, {Environment.ProcessorCount} threads: query {Median(query):#,0} ms, loop on rows in memory {Median(loop):#,0} ms, loop from columns to columns {Median(columns):#,0} ms.");
}

/// <summary>A demand or a supply of an item, on the day it is needed or there.</summary>
record Element(string Item, string Ref, DateOnly Date, double Quantity);

/// <summary>An element as a stretch of its item's axis, which ends at End.</summary>
record Interval(string Item, string Ref, DateOnly Date, double End);

record Point(string Item, double End);

record Segment(string Item, double Start, double End);

record Wanted(string Item, double Start, double End, string? Demand, DateOnly? Needed);

/// <summary>So much of a demand met by a supply, from From on its item's axis; without a supply it is short, without a demand the supply is left over.</summary>
record Peg(string Item, double From, string? Demand, string? Supply, double Quantity, int? DaysLate);

static class Pegging
{
    public static IQueryable<Peg> Match(IQueryable<Element> demand, IQueryable<Element> supply)
    {
        IQueryable<Interval> needed = EndToEnd(demand), there = EndToEnd(supply);

        // Every end, of a demand or a supply, cuts the axis.
        IQueryable<Segment> segments =
            from p in needed.Select(i => new Point(i.Item, i.End)).Union(there.Select(i => new Point(i.Item, i.End)))
            let start = ((double?)p.End).Shift(1).Over(p.Item, p.End)
            select new Segment(p.Item, start ?? 0, p.End);

        // The demand a segment lies in is the first that ends at its end or after it; so is the supply.
        IQueryable<Wanted> wanted = segments.JoinAsOf(
            needed, s => s.End, i => i.End, s => s.Item, i => i.Item,
            (s, i) => new Wanted(s.Item, s.Start, s.End, i == null ? null : i.Ref, i == null ? null : i.Date),
            strategy: AsofStrategy.Forward);
        return wanted.JoinAsOf(
                there, w => w.End, i => i.End, w => w.Item, i => i.Item,
                (w, i) => new Peg(
                    w.Item, w.Start, w.Demand, i == null ? null : i.Ref, w.End - w.Start,
                    i == null || w.Needed == null ? null : (int?)Math.Max(0, i.Date.DayNumber - w.Needed.Value.DayNumber)),
                strategy: AsofStrategy.Forward);
    }

    /// <summary>Each item's elements laid end to end from 0, the earliest first, each as long as its quantity.</summary>
    private static IQueryable<Interval> EndToEnd(IQueryable<Element> elements) =>
        from e in elements
        select new Interval(e.Item, e.Ref, e.Date, e.Quantity.CumSum().Over(e.Item, new { e.Date, e.Ref }));

    /// <summary>The same by hand: a finger on the demand, one on the supply, item by item.</summary>
    public static List<Peg> Walk(Element[] demand, Element[] supply)
    {
        static Dictionary<string, List<Element>> ByItem(Element[] elements)
        {
            Dictionary<string, List<Element>> items = [];
            foreach (Element e in elements)
            {
                if (!items.TryGetValue(e.Item, out List<Element>? own)) items[e.Item] = own = [];
                own.Add(e);
            }
            foreach (List<Element> own in items.Values) own.Sort((a, b) => a.Date != b.Date ? a.Date.CompareTo(b.Date) : string.CompareOrdinal(a.Ref, b.Ref));
            return items;
        }
        Dictionary<string, List<Element>> needed = ByItem(demand), there = ByItem(supply);
        List<Peg> pegs = [];
        foreach (string item in needed.Keys.Union(there.Keys))
        {
            List<Element> d = needed.GetValueOrDefault(item) ?? [], s = there.GetValueOrDefault(item) ?? [];
            int i = 0, j = 0;
            double at = 0;
            double wants = d.Count > 0 ? d[0].Quantity : 0, has = s.Count > 0 ? s[0].Quantity : 0;
            while (i < d.Count || j < s.Count)
            {
                double take = i == d.Count ? has : j == s.Count ? wants : Math.Min(wants, has);
                pegs.Add(new(item, at, i < d.Count ? d[i].Ref : null, j < s.Count ? s[j].Ref : null, take,
                    i < d.Count && j < s.Count ? Math.Max(0, s[j].Date.DayNumber - d[i].Date.DayNumber) : null));
                at += take;
                if (i < d.Count && (wants -= take) == 0 && ++i < d.Count) wants = d[i].Quantity;
                if (j < s.Count && (has -= take) == 0 && ++j < s.Count) has = s[j].Quantity;
            }
        }
        return pegs;
    }
}
