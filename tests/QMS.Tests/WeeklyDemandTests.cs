using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Storage;
using Pl = Polars.CSharp.Polars;

namespace QMS.Tests;

public sealed class WeeklyDemandTests : IDisposable
{
    private readonly string _folder = Directory.CreateTempSubdirectory("qms-demand-").FullName;

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    private static DemandLine Line(string item, string date, double quantity, string warehouse = "1") => new(item, warehouse, DateOnly.Parse(date), quantity);

    private static string[] Weeks(DemandLine[] lines, Replacement[] replacements, string asOf) =>
        [.. WeeklyDemand.Of(lines.AsPolarsQueryable(), replacements.AsPolarsQueryable(), DateOnly.Parse(asOf)).ToList()
            .Select(w => FormattableString.Invariant($"{w.ITEMNUM}/{w.Warehouse} {w.Week:yyyy-MM-dd} {w.Quantity}"))];

    private static readonly Replacement None = new("none", "none", "1", "Y");

    [Fact]
    public void A_kit_received_from_assembly_is_no_demand_but_a_return_offsets_it()
    {
        using RawTables raw = new(("DEMANDHISTORY_RAW", DataFrame.From<HistoryRow>(
        [
            new("component", "1", new(2025, 7, 1), 2, "ASX"), new("kit", "1", new(2025, 7, 1), -2, "ASX"),
            new("returned", "1", new(2025, 7, 2), -1, "REP"), new("sold", "1", new(2025, 7, 3), 3, null), new("untyped", "1", new(2025, 7, 4), -4, null),
        ])));
        // A negative line without a work type is not a kit's receipt.
        using Sources source = new(raw);

        string[] expected = ["component 2", "returned -1", "sold 3", "untyped -4"];
        Assert.Equal(expected, source.Lines().ToList().Select(l => $"{l.ITEMNUM} {l.LQORD}").Order());
    }

    [Fact]
    public void Each_order_line_counts_once_as_it_is_now()
    {
        using RawTables raw = new(("DEMANDHISTORY_RAW", DataFrame.From<HistoryRow>(
        [
            new("unchanged", "1", new(2025, 5, 1), 2, LORD: "1", LLINE: "1"),
            new("changed", "1", new(2025, 5, 1), 5, LORD: "1", LLINE: "2", IS_CHANGED: 1, CHANGE_DATE: new(2025, 5, 9)),
            new("moved", "6", new(2025, 7, 1), 4, LORD: "2", LLINE: "1"),
            new("moved", "5", new(2025, 7, 1), 4, LORD: "2", LLINE: "1", IS_CHANGED: 1, CHANGE_DATE: new(2025, 7, 11)),
            new("line 1 of another order", "1", new(2025, 7, 1), 1, LORD: "3", LLINE: "1"),
        ])));
        // DEMANDHISTORY held only the unchanged lines; a line moved to another warehouse is there in both, the changed latest.
        using Sources source = new(raw);
        IQueryable<DemandLine> lines = source.Lines();

        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", lines.Explain());
        string[] expected = ["changed/1 5", "line 1 of another order/1 1", "moved/5 4", "unchanged/1 2"];
        Assert.Equal(expected, lines.ToList().Select(l => $"{l.ITEMNUM}/{l.Warehouse} {l.LQORD}").Order());
    }

    [Fact]
    public void A_line_is_wanted_on_its_requested_day_but_never_before_it_was_ordered()
    {
        using RawTables raw = new(("DEMANDHISTORY_RAW", DataFrame.From<HistoryRow>(
        [
            new("later", "1", new(2025, 7, 1), 2, LORD: "1", LLINE: "1", LRDTE: new(2025, 7, 21)),
            new("earlier", "1", new(2025, 7, 10), 3, LORD: "1", LLINE: "2", LRDTE: new(2025, 7, 2)),
            new("at once", "1", new(2025, 7, 15), 4, LORD: "1", LLINE: "3"),
        ])));
        using Sources source = new(raw);

        Assert.Equal(["at once 07-15 07-15", "earlier 07-10 07-10", "later 07-01 07-21"],
            source.Orders().ToList().Select(o => $"{o.ITEMNUM} {o.Ordered:MM-dd} {o.Requested:MM-dd}").Order());
        // By the day wanted, a line wanted later leaves a 0 on the day ordered: its item was asked for from then.
        Assert.Equal(["at once 07-15 4", "earlier 07-10 3", "later 07-01 0", "later 07-21 2"],
            source.Lines(DemandDate.Requested).ToList().Select(l => $"{l.ITEMNUM} {l.Date:MM-dd} {l.LQORD}").Order());
        Assert.Equal(source.Lines(DemandDate.Requested).ToList().Select(l => l.ToString()).Order(), source.Lines().ToList().Select(l => l.ToString()).Order());
        Assert.Equal(["at once 07-15", "earlier 07-10", "later 07-01"], source.Lines(DemandDate.Ordered).ToList().Select(l => $"{l.ITEMNUM} {l.Date:MM-dd}").Order());

        // By the day wanted, a line ordered before 18 July but wanted after it is not in that day's history; its item is, from its order.
        Assert.Equal(["at once/1 2025-07-14 4", "earlier/1 2025-07-07 3"],
            [.. WeeklyDemand.Of(source.Lines(DemandDate.Requested), Array.Empty<Replacement>().AsPolarsQueryable(), new(2025, 7, 18)).ToList()
                .Where(w => w.Quantity != 0).Select(w => FormattableString.Invariant($"{w.ITEMNUM}/{w.Warehouse} {w.Week:yyyy-MM-dd} {w.Quantity}")).Order()]);
    }

    [WarehouseFact]
    public void The_lines_are_the_raw_tables_latest_versions_changed_lines_included()
    {
        using RawTables raw = new();
        using Sources source = new(raw);

        List<DemandLine> lines = source.Lines(DemandDate.Ordered).ToList();

        // DEMANDHISTORY's lines, kit receipts left out, were 28,684 with 153,446 pieces: every changed line was missing.
        Assert.Equal(28684 + 1210, lines.Count);
        Assert.Equal(153446 + 9418, lines.Sum(l => l.LQORD), precision: 6);
    }

    [Fact]
    public void Orders_are_summed_by_week_and_weeks_without_any_are_zero()
    {
        Assert.Equal(
            ["a/1 2024-03-04 5", "a/1 2024-03-11 0", "a/1 2024-03-18 -1", "a/1 2024-03-25 0", "a/2 2024-03-18 7", "a/2 2024-03-25 0"],
            Weeks(
                [Line("a", "2024-03-04", 2), Line("a", "2024-03-10", 3), Line("a", "2024-03-18", -1), Line("a", "2024-03-24", 7, "2"), Line("a", "2024-03-29", 9)],
                [None], "2024-03-28"));
    }

    [Theory]
    [InlineData("2024-01-01", "2024-01-01")]
    [InlineData("2024-12-29", "2024-12-23")]
    [InlineData("2025-01-01", "2024-12-30")]
    [InlineData("2025-01-05", "2024-12-30")]
    [InlineData("2025-01-06", "2025-01-06")]
    [InlineData("2025-07-18", "2025-07-14")]
    public void Weeks_start_on_monday_in_every_year(string ordered, string week) =>
        Assert.Equal($"a/1 {week} 1", Weeks([Line("a", ordered, 1)], [None], "2025-07-18")[0]);

    [Fact]
    public void Demand_moves_to_the_newest_replacement_that_has_demand_there()
    {
        DemandLine[] lines =
        [
            Line("old", "2024-03-04", 1), Line("old", "2024-03-04", 2, "2"), Line("old", "2024-03-04", 4, "3"),
            Line("new1", "2024-03-04", 10), Line("new1", "2024-03-04", 20, "2"), Line("new2", "2024-03-04", 100),
            Line("new2x", "2024-03-04", 1000),
        ];

        Assert.Equal(
            ["new1/1 2024-03-04 10", "new1/2 2024-03-04 22", "new2/1 2024-03-04 101", "new2x/1 2024-03-04 1000", "old/3 2024-03-04 4"],
            Weeks(lines, [new("old", "new2", "1", "Y"), new("old", "new1", "1", "Y"), new("old", "new2x", "1", "")], "2024-03-04"));
    }

    [Fact]
    public void Demand_moves_one_step_only()
    {
        Assert.Equal(
            ["b/1 2024-03-04 1", "c/1 2024-03-04 110"],
            Weeks([Line("a", "2024-03-04", 1), Line("b", "2024-03-04", 10), Line("c", "2024-03-04", 100)],
                [new("a", "b", "1", "Y"), new("b", "c", "1", "Y")], "2024-03-04"));
    }

    /// <summary>
    /// The share of weeks without demand was stored with each classification: it takes the same weeks to find it again.
    /// The orders are dated as the Python version counted them, see <see cref="PythonWeeks"/>.
    /// </summary>
    [WarehouseFact]
    public void The_weeks_are_those_the_stored_classification_was_made_from()
    {
        DateOnly asOf = new(2025, 7, 18);
        using DataFrame history = Warehouse.Table("DEMANDHISTORY"), types = Warehouse.Table("ITEM_DEMAND_TYPE");
        using DataFrame lines = PythonWeeks.Redate(history, asOf), replacements = Warehouse.Table("DPS");
        using DataFrame stored = types
            .Filter((Pl.Col("ClassifyDate") == Pl.Lit(asOf)) & (Pl.Col("DemandType") != Pl.Lit("Replaced")))
            .Select("ITEMNUM", "Warehouse", "WeeksWithDemand", "ZeroRatio");

        using DataFrame weeks = WeeklyDemand.Of(lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), asOf).ToDataFrame();

        Dictionary<(string, string), double[]> series = weeks.AsQueryable<DemandWeek>().ToList()
            .GroupBy(w => (w.ITEMNUM, w.Warehouse)).ToDictionary(g => g.Key, g => g.Select(w => w.Quantity).ToArray());
        List<Stored> expected = stored.AsQueryable<Stored>().ToList();
        Assert.Equal(6087, expected.Count);
        Assert.All(expected, e =>
        {
            double[] quantities = series[(e.ITEMNUM, e.Warehouse)], sorted = [.. quantities.Order()];
            double position = 0.95 * (sorted.Length - 1);
            int below = (int)position;
            double cap = sorted[below] + (sorted[Math.Min(below + 1, sorted.Length - 1)] - sorted[below]) * (position - below);
            double[] capped = [.. quantities.Select(q => Math.Min(q, cap))];
            Assert.Equal(e.WeeksWithDemand, capped.Count(q => q > 0));
            Assert.Equal(e.ZeroRatio, capped.Count(q => q == 0) / (double)capped.Length, 12);
        });
        Assert.Equal(lines.AsQueryable<DemandLine>().Sum(l => l.LQORD), weeks.AsQueryable<DemandWeek>().Sum(w => w.Quantity), 6);
    }

    private sealed record Stored(string ITEMNUM, string Warehouse, long WeeksWithDemand, double ZeroRatio);
}
