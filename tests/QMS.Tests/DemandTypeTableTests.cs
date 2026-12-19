using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class DemandTypeTableTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18);
    private static readonly DateTime Morning = new(2026, 12, 13, 9, 30, 0);

    /// <summary>A row of ITEM_DEMAND_TYPE as Python could leave it: without a day.</summary>
    private sealed record TypeRow(
        string ITEMNUM, string Warehouse, string DemandType, long WeeksWithDemand, double ZeroRatio, double? CV, double? TrendSlope, double? SeasonalStrength,
        string ActivityLevel, DateOnly? ClassifyDate);

    private sealed record Master(string ITEMNUM, string? RPFLAG);

    private static string Root() => Path.Combine(Path.GetTempPath(), $"qms-types-{Guid.NewGuid():N}");

    private static (long New, long Changed, long Logged) Update(LakeStore store, DateOnly asOf, DateTime at)
    {
        using TableDelta delta = DemandTypeTable.Update(store, asOf, at);
        return (delta.New.Height, delta.Changed.Height, delta.Log.Height);
    }

    [Fact]
    public void Only_what_differs_is_written_and_logged()
    {
        using TestLake lake = new TestLake(Root(), new(
                ("DEMANDHISTORY_RAW", DataFrame.From<HistoryRow>([new("a", "1", new(2025, 7, 14), 5), new("b", "1", new(2025, 7, 15), 5), new("later", "1", new(2025, 7, 19), 5)])),
                ("DPS", DataFrame.From<Replacement>([])),
                ("IIM", DataFrame.From<Master>([new("a", null), new("b", "Y")]))))
            .Seed(DemandTypeTable.Name, DataFrame.From<TypeRow>(
            [
                new("b", "1", "New Item", 1, 0, 0, null, null, "Dormant", new(2025, 7, 1)),
                new("gone", "1", "Single Demand", 0, 1, null, null, null, "Dormant", null),
            ]))
            .Seed(DemandTypeTable.Log, DataFrame.From<ChangeRow>([]));

        Assert.Equal((1, 1, 3), Update(lake.Store(AsOf), AsOf, Morning));
        Assert.Equal((0, 0, 0), Update(lake.Store(AsOf), AsOf.AddDays(-1), Morning.AddHours(1))); // the same week: nothing but the date differs

        Assert.Equal(
            ["a|New Item|Active|2025-07-18", "b|Replaced|Dormant|2025-07-18", "gone|Single Demand|Dormant|null"],
            lake.Show(DemandTypeTable.Name, AsOf, "ITEMNUM", "DemandType", "ActivityLevel", "ClassifyDate"));
        Assert.Equal(
            [
                "a|ActivityLevel|null|Active|2026-12-13 09:30:00|Demand classification updated",
                "a|DemandType|null|New Item|2026-12-13 09:30:00|Demand classification updated",
                "b|DemandType|New Item|Replaced|2026-12-13 09:30:00|Demand classification updated",
            ],
            lake.Show(DemandTypeTable.Log, AsOf, "ITEMNUM", "FIELD_NAME", "OLD_VALUE", "NEW_VALUE", "CHANGE_DATE", "CHANGE_REASON"));
    }

    private sealed record Classified(DateOnly? ClassifyDate);

    private sealed record Logged(string FIELD_NAME, DateTime CHANGE_DATE);

    /// <summary>
    /// What the corrections change in the stored classification: 59 types and 107 activity levels by the numbering of
    /// weeks, 9 types by trend and seasonality, 3 types and 5 levels by the kits received from assembly, which no longer
    /// count as negative demand (71 types and 112 levels in all, on DEMANDHISTORY); with the changed order lines, which
    /// DEMANDHISTORY left out, 178 types and 223 levels change, and 54 items Python never classified come in; with the
    /// demand by the day wanted rather than ordered, as now, 220 types and 306 levels. The metrics
    /// are new in every row that is not Replaced. The 45 items left, those whose only lines were kits received among them,
    /// are not classified and keep the rows Python stored, of the same day.
    /// </summary>
    [WarehouseFact]
    public void The_warehouse_is_updated_once()
    {
        string root = Root();
        try
        {
            PlanLake lake = Warehouse.InLake(root);

            Assert.Equal((54, 6103, 526), Update(Warehouse.Store(lake, AsOf), AsOf, Morning));
            Assert.Equal((0, 0, 0), Update(Warehouse.Store(lake, AsOf), AsOf, Morning.AddHours(1)));

            LakeStore store = Warehouse.Store(lake, AsOf);
            using DataFrame types = store.Read(DemandTypeTable.Name);
            List<Classified> rows = types.AsQueryable<Classified>().ToList();
            Assert.Equal((6209 + 54, 45), (rows.Count, rows.Count(r => r.ClassifyDate != AsOf)));
            using DataFrame log = store.Read(DemandTypeTable.Log);
            Assert.Equal(["ActivityLevel 306", "DemandType 220"],
                log.AsQueryable<Logged>().ToList().Where(l => l.CHANGE_DATE == Morning).GroupBy(l => l.FIELD_NAME).Select(g => $"{g.Key} {g.Count()}").Order());
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }
}
