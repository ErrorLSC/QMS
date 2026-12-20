using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Planning;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class PlanningTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18); // a Friday; its week began on Monday the 14th

    private static List<CalendarDay> Calendar(DateOnly asOf, int weeks, DayOfWeek start = DayOfWeek.Monday)
    {
        using DataFrame days = PlanCalendar.Of(asOf, weeks, new() { WeekStart = start });
        return days.AsQueryable<CalendarDay>().ToList();
    }

    private static string[] Kept(List<CalendarDay> days) =>
        [.. days.DistinctBy(d => d.Bucket).Select(d => $"{d.Bucket} {d.BucketStart:MM-dd} {d.BucketEnd:MM-dd}")];

    [Fact]
    public void Weeks_from_monday_are_cut_where_a_month_ends()
    {
        List<CalendarDay> days = Calendar(AsOf, 2);

        // From the as-of to the Sunday that ends the horizon's last week; the week of 28 July in two, July's and August's.
        Assert.Equal((AsOf, new DateOnly(2025, 8, 3)), (days[0].Date, days[^1].Date));
        Assert.Equal(["0 07-14 07-20", "1 07-21 07-27", "2 07-28 07-31", "3 08-01 08-03"], Kept(days));
        Assert.All(days, d => Assert.Equal(Buckets.PartialWeek, d.Granularity));
        Assert.All(days, d => Assert.True(d.BucketStart >= d.WeekStart && d.BucketEnd <= d.WeekEnd && d.BucketStart >= d.MonthStart && d.BucketEnd <= d.MonthEnd));
        // The first week began before the as-of; July too, and August runs past the horizon.
        Assert.Equal(["07-14 True", "07-21 False", "07-28 False"], days.DistinctBy(d => d.WeekStart).Select(d => $"{d.WeekStart:MM-dd} {d.WeekIncomplete}"));
        Assert.Equal(["07-01 True", "08-01 True"], days.DistinctBy(d => d.MonthStart).Select(d => $"{d.MonthStart:MM-dd} {d.MonthIncomplete}"));
        Assert.Equal([0L, 0, 0, 1], days.Take(4).Select(d => d.Step));
        Assert.Equal([true, false, false, true], days.Take(4).Select(d => d.IsBusinessDay)); // Friday, the weekend, Monday
    }

    [Fact]
    public void Weeks_may_begin_on_another_day()
    {
        Assert.Equal(["0 07-13 07-19", "1 07-20 07-26", "2 07-27 07-31", "3 08-01 08-02", "4 08-03 08-09"], Kept(Calendar(AsOf, 2, DayOfWeek.Sunday)));
        // Planned on the day its week begins: the first week is whole.
        List<CalendarDay> tuesdays = Calendar(new(2025, 7, 15), 2, DayOfWeek.Tuesday);
        Assert.Equal(["0 07-15 07-21", "1 07-22 07-28", "2 07-29 07-31", "3 08-01 08-04"], Kept(tuesdays));
        Assert.False(tuesdays[0].WeekIncomplete);
        Assert.True(tuesdays[^1].WeekIncomplete);
    }

    private static EtaRow Eta(string line, DateOnly date, double quantity) =>
        new("a", "1", "p", line, "v", "Air", quantity, date, Etas.Single, null, "N", null, 0, null, date < new DateOnly(2025, 7, 14) ? "True" : "False");

    /// <summary>The plan as kept, by partial week, then in buckets of <paramref name="bucket"/>.</summary>
    private static string[] Plan(EtaRow[] etas, ForecastWeek[] forecast, int weeks, string bucket = Buckets.Week, DayOfWeek start = DayOfWeek.Monday, DateOnly? asOf = null)
    {
        DateOnly day = asOf ?? AsOf;
        using DataFrame calendar = PlanCalendar.Of(day, weeks, new() { WeekStart = start });
        IQueryable<InventoryMove> query = InventoryPlan.Of(etas.AsPolarsQueryable(), forecast.AsPolarsQueryable(), calendar.AsQueryable<CalendarDay>(), day);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        using DataFrame kept = query.ToDataFrame();
        IQueryable<InventoryBucket> shown = InventoryPlan.InBuckets(kept.AsQueryable<InventoryMove>(), calendar.AsQueryable<CalendarDay>(), bucket);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", shown.Explain());
        return [.. shown.ToList().Select(m => FormattableString.Invariant(
            $"{m.BucketStart:yyyy-MM-dd} {m.BucketEnd:MM-dd}{(m.Incomplete ? " incomplete" : "")} {m.StockChangeType} {m.QtyChange}"))];
    }

    private static ForecastWeek[] Weekly(params double?[] quantities) =>
        [.. quantities.Select((q, i) => new ForecastWeek("a", "1", "Steady Demand", i + 1, q))];

    [Fact]
    public void Movements_come_in_with_the_etas_and_go_out_with_the_forecast()
    {
        EtaRow[] etas = [Eta("1", new(2025, 7, 1), 3), Eta("2", new(2025, 7, 16), 4), Eta("3", new(2025, 7, 22), 5), Eta("4", new(2025, 7, 23), 6)];

        // What is overdue or due before the as-of comes on it; the forecast's first week is the next; nothing is no movement.
        Assert.Equal(
            ["2025-07-14 07-20 incomplete ETAInbound 7", "2025-07-21 07-27 ETAInbound 11", "2025-07-21 07-27 ForecastDemand -2"],
            Plan(etas, Weekly(2, 0, null), 3));
    }

    [Fact]
    public void The_forecast_goes_out_to_the_planning_horizon_and_so_do_the_etas()
    {
        EtaRow[] etas = [Eta("1", new(2025, 8, 3), 1), Eta("2", new(2025, 8, 4), 2)];

        Assert.Equal(
            ["2025-07-21 07-27 ForecastDemand -1", "2025-07-28 08-03 ETAInbound 1", "2025-07-28 08-03 ForecastDemand -2"],
            Plan(etas, Weekly(1, 2, 3, 4), 2));
    }

    [Fact]
    public void A_week_across_a_month_end_is_kept_in_two_and_adds_up_to_both()
    {
        // The second week, 28 July to 3 August: four days in July, three in August.
        Assert.Equal(
            ["2025-07-21 07-27 ForecastDemand -7", "2025-07-28 07-31 ForecastDemand -4", "2025-08-01 08-03 ForecastDemand -3"],
            Plan([], Weekly(7, 7), 2, Buckets.PartialWeek));
        Assert.Equal(["2025-07-21 07-27 ForecastDemand -7", "2025-07-28 08-03 ForecastDemand -7"], Plan([], Weekly(7, 7), 2));
        Assert.Equal(["2025-07-01 07-31 incomplete ForecastDemand -11", "2025-08-01 08-31 incomplete ForecastDemand -3"], Plan([], Weekly(7, 7), 2, Buckets.Month));
        // Weeks from Sunday: each takes six days of one forecast week and one of the next.
        Assert.Equal(
            ["2025-07-20 07-26 ForecastDemand -6", "2025-07-27 08-02 ForecastDemand -13", "2025-08-03 08-09 incomplete ForecastDemand -2"],
            Plan([], Weekly(7, 14), 2, start: DayOfWeek.Sunday));
    }

    [Fact]
    public void Every_level_comes_from_one_grouping_and_adds_up_the_same()
    {
        using DataFrame calendar = PlanCalendar.Of(AsOf, 6);
        EtaRow[] etas = [Eta("1", new(2025, 7, 30), 5), Eta("2", new(2025, 8, 2), 1)];
        using DataFrame kept = InventoryPlan.Of(etas.AsPolarsQueryable(), Weekly(7, 7, 3.5, 1, 2, 9).AsPolarsQueryable(), calendar.AsQueryable<CalendarDay>(), AsOf).ToDataFrame();

        IQueryable<InventoryBucket> all = InventoryPlan.InBuckets(kept.AsQueryable<InventoryMove>(), calendar.AsQueryable<CalendarDay>());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", all.Explain());
        List<InventoryBucket> rows = all.ToList();

        Assert.Equal(Buckets.All.Order(), rows.Select(r => r.Granularity).Distinct().Order());
        foreach (string kind in new[] { InventoryPlan.Inbound, InventoryPlan.Demand })
            Assert.All(Buckets.All, level => Assert.Equal(
                rows.Where(r => r.Granularity == Buckets.PartialWeek && r.StockChangeType == kind).Sum(r => r.QtyChange),
                rows.Where(r => r.Granularity == level && r.StockChangeType == kind).Sum(r => r.QtyChange), 9));
        // Six weeks of forecast from 21 July to 31 August, the week of 28 July cut by the month's end: seven partial weeks;
        // the as-of's week moves nothing; two months.
        Assert.Equal((7, 6, 2), (rows.Count(r => r.Granularity == Buckets.PartialWeek && r.StockChangeType == InventoryPlan.Demand),
            rows.Where(r => r.Granularity == Buckets.Week).Select(r => r.BucketStart).Distinct().Count(),
            rows.Where(r => r.Granularity == Buckets.Month).Select(r => r.BucketStart).Distinct().Count()));
    }

    [Fact]
    public void An_eta_across_the_year_end_lands_on_its_day()
    {
        DateOnly christmas = new(2025, 12, 24);
        EtaRow[] etas = [Eta("1", new(2025, 12, 31), 1), Eta("2", new(2026, 1, 2), 2)];

        Assert.Equal(["2025-12-01 12-31 incomplete ETAInbound 1", "2026-01-01 01-31 incomplete ETAInbound 2"], Plan(etas, [], 2, Buckets.Month, asOf: christmas));
        Assert.Equal(["2025-12-29 01-04 ETAInbound 3"], Plan(etas, [], 2, asOf: christmas));
        Assert.Equal(["2025-12-29 12-31 ETAInbound 1", "2026-01-01 01-04 ETAInbound 2"], Plan(etas, [], 2, Buckets.PartialWeek, asOf: christmas));
    }
}

public sealed class LakeMigrationTests : IDisposable
{
    private sealed record OldMove(string ITEMNUM, string Warehouse, string YearWeek, string StockChangeType, double QtyChange);

    private sealed record OldEta(string ITEMNUM, string PONUM, DateOnly ETA_Date, string ETA_Week);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-migrate-{Guid.NewGuid():N}");

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    private void Old(PlanLake lake, DateOnly day, params OldMove[] moves)
    {
        using DataFrame rows = DataFrame.From<OldMove>(moves);
        lake.Write(LakeMigration.VirtualStock, rows, day);
    }

    [Fact]
    public void Consolidated_lines_kept_before_were_ordered_the_week_they_shipped()
    {
        PlanLake lake = new(_root);
        DateOnly day = new(2025, 7, 18);
        using (DataFrame rows = DataFrame.From<QMS.Core.Fcl.ConsolidationLine>(
            [new("a", "1", "v", 3, 2, new(2025, 7, 28), "Pulled", 5, 10, 5, 100, 1, 10, 100, day, 9)]))
        using (DataFrame before = rows.Drop("OrderWeek"))
            lake.Write(QMS.Core.Fcl.Consolidation.Name, before, day);

        Assert.Equal([QMS.Core.Fcl.Consolidation.Name], LakeMigration.Run(lake).Select(m => m.Table));
        using DataFrame kept = lake.ReadDay(QMS.Core.Fcl.Consolidation.Name, day, PlanLake.Main);
        Assert.Equal(2, kept.GetValue<long>(0, "OrderWeek"));
        Assert.Empty(LakeMigration.Run(lake));
    }

    [Fact]
    public void Open_cargo_kept_before_has_no_volume()
    {
        PlanLake lake = new(_root);
        DateOnly day = new(2025, 7, 18);
        using (DataFrame rows = DataFrame.From<QMS.Core.Fcl.OpenCargoLine>([new("PO", "1", "a", "1", "v", 5, 100, 10, day, day, null, "Load", 0, day, 0, 100, 10, day)]))
        using (DataFrame before = rows.Drop("Litres", "InTimeWeek"))
            lake.Write(QMS.Core.Fcl.Consolidation.OpenName, before, day);

        Assert.Equal([QMS.Core.Fcl.Consolidation.OpenName], LakeMigration.Run(lake).Select(m => m.Table));
        using DataFrame kept = lake.ReadDay(QMS.Core.Fcl.Consolidation.OpenName, day, PlanLake.Main);
        QMS.Core.Fcl.OpenCargoLine line = Assert.Single(kept.AsQueryable<QMS.Core.Fcl.OpenCargoLine>().ToList());
        Assert.Equal((100.0, null, null), (line.Kg, line.Litres, line.InTimeWeek));
        Assert.Empty(LakeMigration.Run(lake));
    }

    [Fact]
    public void Sea_charges_kept_before_have_no_rules()
    {
        PlanLake lake = new(_root);
        DateOnly day = new(2025, 7, 18);
        using (DataFrame rows = DataFrame.From<QMS.Core.Fcl.LaneRow>([new("v", 1, 2, 3, 18_000, 28_000, 4, day)]))
        using (DataFrame before = rows.Drop("StoragePerM3Week", "CapitalPerYear", "MaxEarlyWeeks", "MaxWait", "Sailings"))
            lake.Write(QMS.Core.Fcl.Loading.Lanes, before, day);

        Assert.Equal([QMS.Core.Fcl.Loading.Lanes], LakeMigration.Run(lake).Select(m => m.Table));
        using DataFrame kept = lake.ReadDay(QMS.Core.Fcl.Loading.Lanes, day, PlanLake.Main);
        Assert.Equal(new("v", 1, 2, 3, 18_000, 28_000, 4, day), Assert.Single(kept.AsQueryable<QMS.Core.Fcl.LaneRow>().ToList()));
        Assert.Empty(LakeMigration.Run(lake));
    }

    [Fact]
    public void Columns_renamed_since_are_read_by_their_names_of_now_before_the_migration_and_in_the_plans_published_before()
    {
        PlanLake lake = new(_root);
        DateOnly day = new(2025, 7, 18);
        QMS.Core.Fcl.LaneRow lane = new("v", 1, 2, 3, 18_000, 28_000, 4, day, 5, 0.1, 6, 2, 8);
        using (DataFrame rows = DataFrame.From<QMS.Core.Fcl.LaneRow>([lane]))
        using (DataFrame before = rows.Rename(("ContainerPrice", "BoxPrice"), ("ContainerKg", "BoxKg"), ("ContainerLitres", "BoxLitres")))
            lake.Write(QMS.Core.Fcl.Loading.Lanes, before, day);
        long? version = lake.SnapshotOf(QMS.Core.Fcl.Loading.Lanes, PlanLake.Tag(day));
        QMS.Core.Fcl.LaneRow[] Read(params DataFrame?[] read) => [.. read.Select(rows => { using (rows) return Assert.Single(rows!.AsQueryable<QMS.Core.Fcl.LaneRow>().ToList()); })];
        QMS.Core.Fcl.LaneRow[] Everywhere() => Read(lake.Published(QMS.Core.Fcl.Loading.Lanes, day), lake.ReadDay(QMS.Core.Fcl.Loading.Lanes, day, PlanLake.Main), lake.Read(QMS.Core.Fcl.Loading.Lanes, day), lake.Read(QMS.Core.Fcl.Loading.Lanes, null, PlanLake.Tag(day)));

        Assert.All(Everywhere(), l => Assert.Equal(lane, l));
        LakeMigrated done = Assert.Single(LakeMigration.Run(lake));
        Assert.Equal("renamed BoxPrice to ContainerPrice, BoxKg to ContainerKg, BoxLitres to ContainerLitres", done.Done);
        Assert.Empty(LakeMigration.Run(lake));
        Assert.All(Everywhere(), l => Assert.Equal(lane, l));
        Assert.Equal((version, version), (lake.SnapshotOf(QMS.Core.Fcl.Loading.Lanes, PlanLake.Tag(day)), lake.SnapshotOf(QMS.Core.Fcl.Loading.Lanes, PlanLake.Main))); // what was decided on it stands

        // The next run writes by the new names.
        using DataFrame next = DataFrame.From<QMS.Core.Fcl.LaneRow>([lane with { ContainerPrice = 9 }]);
        lake.WriteDraft(QMS.Core.Fcl.Loading.Lanes, next, day);
        lake.Publish(QMS.Core.Fcl.Loading.Lanes, day);
        Assert.All(Everywhere(), l => Assert.Equal(9, l.ContainerPrice));
    }

    [Fact]
    public void An_earlier_lake_gets_the_inventory_plan_and_loses_the_eta_week_in_place()
    {
        DateOnly july11 = new(2025, 7, 11), july18 = new(2025, 7, 18);
        PlanLake published = new(_root), reviewed = new(_root, review: true);
        Old(published, july11, new("a", "1", "2025-28W", "ETAInbound", 3), new("a", "1", "2020-53W", "ForecastDemand", -1));
        Old(published, july18, new OldMove("a", "1", "2025-29W", "ETAInbound", 4));
        Old(reviewed, new(2025, 7, 25), new OldMove("b", "1", "2026-01W", "ForecastDemand", -2)); // a draft, not published
        using (DataFrame etas = DataFrame.From<OldEta>([new("a", "p", july18, "2025-29W")]))
            published.Write(EtaTable.Name, etas, july18);

        IReadOnlyList<LakeMigrated> done = LakeMigration.Run(published);

        Assert.Equal([EtaTable.Name, LakeMigration.VirtualStock, InventoryPlan.Name, EtaTable.Name], done.Select(m => m.Table)); // the last: its LeadTimeSource
        Assert.False(published.Has(LakeMigration.VirtualStock));
        using (DataFrame eta = published.ReadDay(EtaTable.Name, july18, PlanLake.Main))
            Assert.DoesNotContain(LakeMigration.EtaWeek, eta.Columns);
        // An ISO week's text as its Monday and Sunday, on each day kept; the tags of the days and the draft as they were.
        using (DataFrame main = published.Read(InventoryPlan.Name, null))
            Assert.Equal(
                ["2020-12-28 2021-01-03 2025-07-11", "2025-07-07 2025-07-13 2025-07-11", "2025-07-14 2025-07-20 2025-07-18"],
                main.AsQueryable<NewMove>().ToList().Select(m => $"{m.BucketStart:yyyy-MM-dd} {m.BucketEnd:yyyy-MM-dd} {m.PlanDate:yyyy-MM-dd}").Order());
        using (DataFrame tagged = published.Read(InventoryPlan.Name, july11, PlanLake.Tag(july11))) Assert.Equal(2, tagged.Height);
        using (DataFrame draft = published.Read(InventoryPlan.Name, new(2025, 7, 25), PlanLake.Draft))
            Assert.Equal([new DateOnly(2025, 12, 29)], draft.AsQueryable<NewMove>().ToList().Select(m => m.BucketStart));
        using (DataFrame shape = published.Shape(InventoryPlan.Name))
            Assert.Equal(["ITEMNUM", "Warehouse", "BucketStart", "BucketEnd", "StockChangeType", "QtyChange"], shape.Columns);

        Assert.Empty(LakeMigration.Run(published));
    }

    private sealed record OldDay(DateOnly Date, long Bucket, DateOnly BucketStart, DateOnly BucketEnd, string Granularity, bool Partial, bool IsBusinessDay, long Step);

    [Fact]
    public void A_calendar_kept_by_weeks_gets_its_weeks_and_months_in_place_and_keeps_its_granularity()
    {
        DateOnly july18 = new(2025, 7, 18);
        PlanLake lake = new(_root);
        using (DataFrame days = DataFrame.From<OldDay>(
        [
            new(july18, 0, new(2025, 7, 14), new(2025, 7, 20), Buckets.Week, true, true, 0),
            new(new(2025, 7, 31), 2, new(2025, 7, 28), new(2025, 8, 3), Buckets.Week, false, true, 2),
        ]))
            lake.Write(PlanCalendar.Name, days, july18);

        Assert.Equal([PlanCalendar.Name], LakeMigration.Run(lake).Select(m => m.Table));

        using DataFrame migrated = lake.ReadDay(PlanCalendar.Name, july18, PlanLake.Main);
        Assert.DoesNotContain("Partial", migrated.Columns);
        Assert.Equal(
            ["07-18 week 07-14 07-20 True 07-01 07-31 ", "07-31 week 07-28 08-03 False 07-01 07-31 "],
            migrated.AsQueryable<CalendarDay>().ToList().Select(d =>
                $"{d.Date:MM-dd} {d.Granularity} {d.WeekStart:MM-dd} {d.WeekEnd:MM-dd} {d.WeekIncomplete} {d.MonthStart:MM-dd} {d.MonthEnd:MM-dd} {d.MonthIncomplete}"));
        Assert.Empty(LakeMigration.Run(lake));
    }

    [Fact]
    public void A_draft_that_was_main_moves_with_it_and_can_still_be_published()
    {
        DateOnly july18 = new(2025, 7, 18), july25 = new(2025, 7, 25);
        PlanLake published = new(_root), reviewed = new(_root, review: true);
        using (DataFrame days = DataFrame.From<OldDay>([new(july18, 0, new(2025, 7, 14), new(2025, 7, 20), Buckets.Week, true, true, 0)]))
            published.Write(PlanCalendar.Name, days, july18);
        Iceberg.CreateBranch(published.Location(PlanCalendar.Name), PlanLake.Draft, ifNotExists: true); // a draft just published: main's snapshot

        LakeMigration.Run(published);
        Assert.Equal(published.SnapshotOf(PlanCalendar.Name, PlanLake.Main), published.SnapshotOf(PlanCalendar.Name, PlanLake.Draft));

        using (DataFrame next = PlanCalendar.Of(july25, 1)) reviewed.WriteDraft(PlanCalendar.Name, next, july25);
        Assert.True(published.Publish(PlanCalendar.Name, july25));
    }

    private sealed record NewMove(DateOnly BucketStart, DateOnly BucketEnd, DateOnly PlanDate);
}
