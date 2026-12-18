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

    private static List<CalendarDay> Calendar(DateOnly asOf, int weeks, string bucket = Buckets.Week, DayOfWeek start = DayOfWeek.Monday)
    {
        using DataFrame days = PlanCalendar.Of(asOf, weeks, new() { Bucket = bucket, WeekStart = start });
        return days.AsQueryable<CalendarDay>().ToList();
    }

    private static string[] Buckets_(List<CalendarDay> days) =>
        [.. days.DistinctBy(d => d.Bucket).Select(d => $"{d.Bucket} {d.BucketStart:MM-dd} {d.BucketEnd:MM-dd}{(d.Partial ? " partial" : "")}")];

    [Fact]
    public void Weeks_from_monday_are_the_forecasts_weeks()
    {
        List<CalendarDay> days = Calendar(AsOf, 2);

        // From the as-of to the Sunday that ends the horizon's last week.
        Assert.Equal((AsOf, new DateOnly(2025, 8, 3)), (days[0].Date, days[^1].Date));
        // The first week began on Monday, before the as-of: the plan holds only its last days.
        Assert.Equal(["0 07-14 07-20 partial", "1 07-21 07-27", "2 07-28 08-03"], Buckets_(days));
        Assert.Equal([0L, 0, 0, 1], days.Take(4).Select(d => d.Step));
        Assert.Equal([true, false, false, true], days.Take(4).Select(d => d.IsBusinessDay)); // Friday, the weekend, Monday
        Assert.All(days, d => Assert.Equal(Buckets.Week, d.Granularity));
    }

    [Fact]
    public void Weeks_may_begin_on_another_day_and_the_last_runs_past_the_horizon()
    {
        Assert.Equal(["0 07-13 07-19 partial", "1 07-20 07-26", "2 07-27 08-02", "3 08-03 08-09 partial"], Buckets_(Calendar(AsOf, 2, start: DayOfWeek.Sunday)));
        // Planned on the day its week begins: the first week is whole.
        Assert.Equal(["0 07-15 07-21", "1 07-22 07-28", "2 07-29 08-04 partial"], Buckets_(Calendar(new(2025, 7, 15), 2, start: DayOfWeek.Tuesday)));
    }

    [Fact]
    public void Months_and_days_are_buckets_too()
    {
        Assert.Equal(["0 07-01 07-31 partial", "1 08-01 08-31 partial"], Buckets_(Calendar(AsOf, 2, Buckets.Month)));
        List<CalendarDay> days = Calendar(AsOf, 1, Buckets.Day);
        Assert.Equal(10, days.Count);
        Assert.All(days, d => Assert.Equal((d.Date, d.Date, false), (d.BucketStart, d.BucketEnd, d.Partial)));
    }

    private static EtaRow Eta(string line, DateOnly date, double quantity) =>
        new("a", "1", "p", line, "v", "Air", quantity, date, Etas.Single, null, "N", null, 0, null, date < new DateOnly(2025, 7, 14) ? "True" : "False");

    private static string[] Plan(EtaRow[] etas, ForecastWeek[] forecast, int weeks, string bucket = Buckets.Week, DayOfWeek start = DayOfWeek.Monday, DateOnly? asOf = null)
    {
        DateOnly day = asOf ?? AsOf;
        using DataFrame calendar = PlanCalendar.Of(day, weeks, new() { Bucket = bucket, WeekStart = start });
        IQueryable<InventoryMove> query = InventoryPlan.Of(etas.AsPolarsQueryable(), forecast.AsPolarsQueryable(), calendar.AsQueryable<CalendarDay>(), day);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        return [.. query.ToList().Select(m => FormattableString.Invariant($"{m.BucketStart:yyyy-MM-dd} {m.BucketEnd:MM-dd} {m.StockChangeType} {m.QtyChange}"))];
    }

    private static ForecastWeek[] Weekly(params double?[] quantities) =>
        [.. quantities.Select((q, i) => new ForecastWeek("a", "1", "Steady Demand", i + 1, q))];

    [Fact]
    public void Movements_come_in_with_the_etas_and_go_out_with_the_forecast()
    {
        EtaRow[] etas = [Eta("1", new(2025, 7, 1), 3), Eta("2", new(2025, 7, 16), 4), Eta("3", new(2025, 7, 22), 5), Eta("4", new(2025, 7, 23), 6)];

        // What is overdue or due before the as-of comes on it; the forecast's first week is the next; nothing is no movement.
        Assert.Equal(
            ["2025-07-14 07-20 ETAInbound 7", "2025-07-21 07-27 ETAInbound 11", "2025-07-21 07-27 ForecastDemand -2"],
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
    public void A_week_across_two_buckets_is_shared_by_its_days()
    {
        // The second week, 28 July to 3 August: four days in July, three in August.
        Assert.Equal(["2025-07-01 07-31 ForecastDemand -11", "2025-08-01 08-31 ForecastDemand -3"], Plan([], Weekly(7, 7), 2, Buckets.Month));
        // Weeks from Sunday: each takes six days of one forecast week and one of the next.
        Assert.Equal(
            ["2025-07-20 07-26 ForecastDemand -6", "2025-07-27 08-02 ForecastDemand -13", "2025-08-03 08-09 ForecastDemand -2"],
            Plan([], Weekly(7, 14), 2, start: DayOfWeek.Sunday));
        Assert.Equal(7, Plan([], Weekly(7), 1, Buckets.Day).Length);
    }

    [Fact]
    public void An_eta_across_the_year_end_lands_on_its_day()
    {
        DateOnly christmas = new(2025, 12, 24);
        EtaRow[] etas = [Eta("1", new(2025, 12, 31), 1), Eta("2", new(2026, 1, 2), 2)];

        Assert.Equal(["2025-12-01 12-31 ETAInbound 1", "2026-01-01 01-31 ETAInbound 2"], Plan(etas, [], 2, Buckets.Month, asOf: christmas));
        Assert.Equal(["2025-12-29 01-04 ETAInbound 3"], Plan(etas, [], 2, asOf: christmas));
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

        Assert.Equal([EtaTable.Name, LakeMigration.VirtualStock, InventoryPlan.Name], done.Select(m => m.Table));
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

    private sealed record NewMove(DateOnly BucketStart, DateOnly BucketEnd, DateOnly PlanDate);
}
