using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Storage;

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
        using var database = new DuckDbAdbc(Path.Combine(_folder, "d.duckdb"));
        database.Execute("CREATE TABLE DEMANDHISTORY (ITEMNUM VARCHAR, Warehouse VARCHAR, LODTE DATE, LQORD DOUBLE, SBSWKT VARCHAR)");
        database.Execute("""
            INSERT INTO DEMANDHISTORY VALUES ('component', '1', '2025-07-01', 2, 'ASX'), ('kit', '1', '2025-07-01', -2, 'ASX'),
                ('returned', '1', '2025-07-02', -1, 'REP'), ('sold', '1', '2025-07-03', 3, NULL), ('untyped', '1', '2025-07-04', -4, NULL)
            """);

        // A negative line without a work type is not a kit's receipt: IS DISTINCT FROM keeps it, as the store's reading does.
        using DataFrame lines = database.Query(DemandHistory.Lines);
        using Sources source = new(new DuckDbStore(database));

        string[] expected = ["component 2", "returned -1", "sold 3", "untyped -4"];
        Assert.Equal(expected, lines.AsQueryable<DemandLine>().ToList().Select(l => $"{l.ITEMNUM} {l.LQORD}").Order());
        Assert.Equal(expected, source.Lines().ToList().Select(l => $"{l.ITEMNUM} {l.LQORD}").Order());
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
        string path = Path.Combine(_folder, "warehouse.duckdb");
        SqliteImport.Run(WarehouseFactAttribute.Database, path);
        using var warehouse = new DuckDbAdbc(path);
        using DataFrame lines = PythonWeeks.Redate(warehouse.Query("SELECT * FROM DEMANDHISTORY"), asOf), replacements = warehouse.Query("SELECT * FROM DPS");
        using DataFrame stored = warehouse.Query(
            "SELECT ITEMNUM, Warehouse, WeeksWithDemand, ZeroRatio FROM ITEM_DEMAND_TYPE WHERE ClassifyDate = '2025-07-18' AND DemandType <> 'Replaced'");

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
