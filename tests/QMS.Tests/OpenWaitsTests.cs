using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Eta;
using QMS.Core.LeadTime;

namespace QMS.Tests;

public sealed class OpenWaitsTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18);

    private static WaitQuantiles Of(double vendorLines, params LineWait[] waits)
    {
        IQueryable<WaitQuantiles> query = OpenWaits.Quantiles(waits.AsPolarsQueryable(), new[] { new ItemSupply("i", "v", "1") }.AsPolarsQueryable(), vendorLines);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        return Assert.Single(query.ToList());
    }

    private static IEnumerable<LineWait> Lines(string item, bool done, params long[] days) => days.Select(d => new LineWait(item, "1", "v", d, done));

    [Fact]
    public void The_curve_is_kaplan_and_meiers()
    {
        // The vendor's lines are the item's own here, and weigh as many again: the curve is the same.
        // 10 lines: done after 2, 4, 4, 7, 9; open since 3, 4, 8, 20, 20. Still waiting: 0.9 after 2, × 6/8 = 0.675 after 4 (the
        // line open for 4 days waits on that day still), × 4/5 = 0.54 after 7, × 2/3 = 0.36 after 9.
        LineWait[] waits = [.. Lines("i", true, 2, 4, 4, 7, 9), .. Lines("i", false, 3, 4, 8, 20, 20)];
        WaitQuantiles found = Of(10, waits);
        Assert.Equal((9, 9), (found.Q60, found.Q90)); // 0.1 is never reached: nothing seen to end after more than 9
        Assert.Equal(4, Of(10, [.. Lines("i", true, 2, 4, 4, 7, 9)]).Q60); // only the done: three of five by the fourth day
        Assert.Equal((5, 5), (Of(10, [.. Lines("i", true, 5)]).Q60, Of(10, [.. Lines("i", true, 5)]).Q90)); // all done at once: 0
    }

    [Fact]
    public void An_item_with_few_lines_leans_on_its_vendors()
    {
        // Its one line took 2 days, the vendor's other nine 30: 1 + 4/10 of 5 done by the second day, 0.28.
        LineWait[] waits = [.. Lines("i", true, 2), .. Lines("other", true, [.. Enumerable.Repeat(30L, 9)])];
        Assert.Equal(30, Of(4, waits).Q60);
        // Six of its own outweigh them: 6 + 4 × 6/15 of 10.
        Assert.Equal(2, Of(4, [.. Lines("i", true, [.. Enumerable.Repeat(2L, 6)]), .. Lines("other", true, [.. Enumerable.Repeat(30L, 9)])]).Q60);
    }

    private static Delivery Came(string po, string line, int entered, int invoiced, int delivered) =>
        new(po, line, "v", "1", "i", AsOf.AddDays(-invoiced), AsOf.AddDays(-delivered), entered - invoiced, invoiced - delivered, "Air");

    private static OpenLine Open(string po, string line, int entered, double remaining, double inTransit, int? invoice) =>
        new(po, line, "i", "1", "v", 10, remaining, inTransit, AsOf.AddDays(-entered), invoice == null ? null : AsOf.AddDays(-invoice.Value), "Air", null);

    [Fact]
    public void A_line_is_done_with_its_last_invoice_and_waits_as_long_as_one_is_to_come()
    {
        Delivery[] came = [Came("p1", "1", 50, 40, 30), Came("p2", "1", 60, 50, 45), Came("p2", "1-1", 60, 20, 10), Came("p3", "1", 70, 60, 55)];
        OpenLine[] open =
        [
            Open("p3", "1-1", 70, 4, 0, null), // a batch to come
            Open("p4", "2", 25, 5, 5, 5), // on its way
            Open("p5", "1", 15, 5, 0, -30), // a date promised, not shipped
            Open("p6", "1", 15, -3, 0, null), // nothing left to come
        ];
        IQueryable<LineWait> At(DateOnly day) => OpenWaits.Of(came.AsPolarsQueryable(), open.AsPolarsQueryable(), day);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", At(AsOf).Explain());

        Assert.Equal([(10, true), (15, false), (20, true), (40, true), (70, false)], At(AsOf).ToList().Select(w => ((int)w.Days, w.Done)).Order());
        // Thirty days before: p4 and p5 not entered, p2 with a batch to come, p3 as it is; p1 invoiced, if not delivered for long.
        Assert.Equal([(10, true), (30, false), (40, false)], At(AsOf.AddDays(-30)).ToList().Select(w => ((int)w.Days, w.Done)).Order());
    }

    [Fact]
    public void The_stats_take_the_percentiles_and_leave_the_deliveries_figures()
    {
        Delivery[] came = [Came("p1", "1", 30, 28, 20), Came("p2", "1", 40, 37, 30)];
        OpenLine[] open = [Open("p3", "1", 60, 5, 0, null), Open("p4", "1", 60, 5, 0, null), Open("p5", "1", 2, 5, 5, 0)];
        PrepareStats before = Assert.Single(PrepareLeadTimes.Of(came.AsPolarsQueryable(), AsOf).ToList());
        IQueryable<PrepareStats> query = PrepareLeadTimes.Of(came.AsPolarsQueryable(), open.AsPolarsQueryable(), AsOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        PrepareStats after = Assert.Single(query.ToList());

        Assert.Equal((2, 2.6), (before.SampleCount, before.Q60PrepDays!.Value), new Near());
        Assert.Equal(3, after.Q60PrepDays); // 2, 2, 3 done and two still waiting after 60: 40 % left after the third day
        Assert.Equal(before with { Q60PrepDays = null, Q90PrepDays = null }, after with { Q60PrepDays = null, Q90PrepDays = null });
    }

    private sealed class Near : IEqualityComparer<(long, double)>
    {
        public bool Equals((long, double) x, (long, double) y) => x.Item1 == y.Item1 && Math.Abs(x.Item2 - y.Item2) < 1e-9;
        public int GetHashCode((long, double) obj) => 0;
    }
}
