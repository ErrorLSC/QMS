using System.Globalization;
using System.Text.RegularExpressions;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Network;
using QMS.Core.Route;
using QMS.Core.Runs;
using QMS.Core.Scenarios;
using QMS.Core.Storage;
using QMS.Web;

namespace QMS.Tests;

public sealed class ForecastBasisTests
{
    private static readonly DateOnly July21 = new(2025, 7, 21);

    private static IReadOnlyList<DateOnly> Months(int from, int to) => ForecastBases.MonthsOf(new(2025, from, 15), new(2025, to, 2));

    [Theory]
    [InlineData(ForecastBasis.Even, 100, new[] { 33.33, 33.33, 33.34 })]
    [InlineData(ForecastBasis.Rising, 60, new[] { 10.0, 20, 30 })]
    [InlineData(ForecastBasis.Falling, 60, new[] { 30.0, 20, 10 })]
    public void A_total_is_spread_and_comes_to_the_total(string shape, double total, double[] expected)
    {
        IReadOnlyList<MonthPieces> spread = ForecastBases.Spread(total, Months(8, 10), shape);
        Assert.Equal(expected, spread.Select(m => m.Quantity));
        Assert.Equal(total, spread.Sum(m => m.Quantity), 9);
        Assert.Equal(new DateOnly(2025, 8, 1), spread[0].Month);
    }

    [Fact]
    public void Like_another_a_month_is_whole_before_the_forecast_begins_and_after_it_ends()
    {
        // 7 a week, then 14: 1 a day, 2 a day from the 28th on. July begins before the forecast, September after its end.
        IReadOnlyList<MonthPieces> months = ForecastBases.Scaled([7, 14], July21, Months(7, 9), 1.5);
        Assert.Equal([1.5 * (27 + 2 * 4), 1.5 * 62, 1.5 * 60], months.Select(m => m.Quantity));
    }

    [Fact]
    public void A_basis_says_what_it_is_and_is_kept_whole()
    {
        ForecastBasis like = new(ForecastBasis.Like, "x", "1", 1.5), total = new(ForecastBasis.Total, Pieces: 1200, Shape: ForecastBasis.Even);
        Assert.Equal(("Based on item x at warehouse 1, factor 1.5", "Total 1,200, evenly distributed"), (like.Said, total.Said));
        Assert.Equal((like, total), (ForecastBasis.Parse(like.ToJson()), ForecastBasis.Parse(total.ToJson())));
        Assert.Throws<ArgumentException>(() => Months(9, 8));
        Assert.Throws<ArgumentException>(() => ForecastBases.Spread(-1, Months(8, 8), ForecastBasis.Even));
    }

    [Fact]
    public void A_planners_safety_stock_counts_only_where_the_formula_has_none_natively()
    {
        DateOnly day = new(2025, 7, 18);
        DemandClass Class(string item, string type) => new(item, "1", type, 1, 0, 1, null, null, "Active", day);
        ItemSafety Computed(string item, double? level, double pieces) => new(item, "1", level, pieces, pieces, day);
        IQueryable<ItemSafety> laid = NewProducts.Laid(
            new[] { Computed("new", null, 0), Computed("hand", null, 9), Computed("grown", 0.9, 3), Computed("single", null, 0), Computed("none", null, 0) }.AsPolarsQueryable(),
            new[] { Class("new", "New Item"), Class("hand", "New Item"), Class("grown", "Steady Demand"), Class("single", "Single Demand"), Class("none", "New Item") }.AsPolarsQueryable(),
            new[] { "new", "hand", "grown", "single" }.Select(i => new GivenSafety(i, "1", 5, 0)).AsPolarsQueryable());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", laid.Explain());
        Assert.Equal(["grown 3 3", "hand 5 9", "new 5 5", "none 0 0", "single 0 0"], laid.ToList().OrderBy(s => s.ITEMNUM).Select(s => $"{s.ITEMNUM} {s.DynamicSafetyStock} {s.FinalSafetyStock}"));
    }

    [Fact]
    public void A_first_stock_is_wanted_when_the_forecast_begins_not_before_natively()
    {
        DateOnly friday = new(2025, 7, 18); // the forecast's first week begins on the 21st
        static ForecastAdjustment From(string item, int month, double? safety) => new(item, "1", new(2025, month, 1), new DateOnly(2025, month, 1).AddMonths(2).AddDays(-1), 30, "why", Safety: safety);
        List<GivenSafety> given = ForecastAdjustments.Safeties([From("begun", 7, 4), From("autumn", 10, 5), From("autumn", 12, 5), From("none", 9, null), From("far", 12, 6)], friday, 12);
        // October the 1st is a Wednesday of the week from 29 September: the 11th after that of the 14th of July. December is beyond.
        Assert.Equal([new("begun", "1", 4, 0), new("autumn", "1", 5, 11)], given);

        ForecastWeek[] weeks = [.. new[] { "autumn", "begun" }.SelectMany(i => Enumerable.Range(1, 12).Select(s => new ForecastWeek(i, "1", DemandForecast.ColdStart, s, s == 12 ? 7 : null)))];
        NetForecast net = new(weeks.AsPolarsQueryable(), [], new HashSet<(string, string)>(), [], weeks.AsPolarsQueryable());
        IQueryable<ForecastWeek> planned = net.Stocked([.. given.Where(g => g.Step > 0)]).Planned;
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", planned.Explain());
        Assert.Equal(["autumn 11 5", "autumn 12 7", "begun 12 7"], planned.ToList().Where(w => w.Quantity != null).Select(w => $"{w.ITEMNUM} {w.Step} {w.Quantity}").Order(StringComparer.Ordinal));
    }

    [Fact]
    public void A_forecast_says_how_it_does_and_what_follows_it()
    {
        ForecastEntry entry = Assert.Single(ForecastEntry.Of([
            new("n", "1", new(2025, 9, 1), new(2025, 9, 30), 60, "why"), new("n", "1", new(2025, 8, 1), new(2025, 8, 31), 31, "why")]));
        Assert.Equal((new DateOnly(2025, 8, 1), new DateOnly(2025, 9, 30), "31 to 60 pieces per month, 91 in total"), (entry.From, entry.To, entry.Pieces));
        DemandLine Ordered(int month, int day, double pieces) => new("n", "1", new(2025, month, day), pieces);
        DateOnly since = new(2025, 7, 18);
        Assert.Null(new ForecastFollow([], null).Said(entry, since, new(2025, 7, 25)));
        // To the 11th, ten days after its first: 10 foreseen. An order before it began is not of it.
        Assert.Equal("Ordered 7 of 10 forecast since 2025-08-01.", new ForecastFollow([Ordered(7, 20, 5), Ordered(8, 5, 7), Ordered(8, 12, 9)], null).Said(entry, since, new(2025, 8, 11)));
        Assert.EndsWith("Expires in 15 days; the statistical forecast of 22 per four weeks applies afterwards.", new ForecastFollow([Ordered(8, 5, 7)], 22).Said(entry, since, new(2025, 9, 15)));
        Assert.EndsWith("no forecast will be available.", new ForecastFollow([Ordered(8, 5, 7)], null).Said(entry, since, new(2025, 9, 15)));
        Assert.EndsWith("the item will no longer be planned.", new ForecastFollow([], null).Said(entry, since, new(2025, 9, 15)));
    }
}

/// <summary>Any method on one item, tried on its past.</summary>
public sealed class ForecastTrialTests : IDisposable
{
    private static readonly DateOnly Friday = new(2025, 7, 18);

    private sealed record Row(string LORD, string LLINE, string ITEMNUM, string Warehouse, DateOnly LODTE, DateOnly? LRDTE, double LQORD, string? SBSWKT, long IS_CHANGED, DateOnly? CHANGE_DATE, string? HCUST);

    private readonly string _root = Directory.CreateTempSubdirectory("qms-trial-").FullName;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    /// <summary>Item "seldom": 8 every fourth week, the last three weeks ago. "up": a piece a week more each week for 40 weeks. "flat": 7 a week. "old": replaced by flat, 3 a week. "lately": three weeks.</summary>
    private Sources Read()
    {
        Row Ordered(string item, int ago, double pieces) => new($"{item}{ago}", "1", item, "1", Friday.AddDays(-7 * ago), Friday.AddDays(-7 * ago), pieces, null, 0, null, "c");
        RawTables master = new(
            ("DEMANDHISTORY_RAW", DataFrame.From<Row>([
                .. Enumerable.Range(0, 40).SelectMany(w => new[] { Ordered("up", w, 40 - w), Ordered("flat", w, 4), Ordered("old", w, 3) }), .. Enumerable.Range(0, 3).Select(w => Ordered("lately", w, 5)),
                .. Enumerable.Range(0, 10).Select(k => Ordered("seldom", 4 * k + 3, 8))])),
            ("DPS", DataFrame.From<Replacement>([new("old", "flat", "1", "Y")])));
        PlanLake lake = new(Path.Combine(_root, "lake"));
        using DataFrame classes = DataFrame.From<DemandClass>([new("flat", "1", "Steady Demand", 40, 0, 0.1, null, null, "Active", Friday), new("up", "1", "Trended Demand", 40, 0, 0.5, 1, null, "Active", Friday)]);
        lake.Write(DemandTypeTable.Name, classes, Friday);
        return new(new LakeStore(lake, master, Friday));
    }

    private static ForecastDraft By(Sources source, string item, string method) => ForecastBases.Of(
        source, Friday, item, "1", new(2025, 8, 1), new(2025, 9, 1), new(ForecastBasis.ByMethod, Statistic: method), new(), new(), CargoRules.None);

    [Fact]
    public void The_method_that_fits_comes_first_and_is_worked_out_as_asked()
    {
        using Sources source = Read();
        MethodTrials up = ForecastTrials.Of(source, Friday, "up", "1", new());
        Assert.Equal((DemandForecast.Methods.Count, ForecastTrials.MostCuts), (up.Methods.Count, up.Cuts));
        // The line meets a rising demand, but for the cap on the last weeks; the mean is always behind.
        Assert.Equal("Trended Demand", up.Methods[0].Method);
        MethodTrial mean = up.Methods.Single(t => t.Method == DemandForecast.WeightedMean), line = up.Methods[0];
        Assert.True(line.Error < 0.1 && mean.Error > 2 * line.Error && mean.Bias < 0, $"{line} {mean}");
        // In the plan: what the settings put in the type's place.
        Assert.Equal(DemandForecast.WeightedMean, Assert.Single(up.Methods, t => t.InUse).Method);
        // Weeks 1 to 6 before the last whole one, four weeks each, are weeks 39 down to 16 of 40.
        Assert.Equal(Enumerable.Range(16, 24).Sum(), up.Came);

        ForecastDraft drawn = By(source, "up", "Trended Demand");
        Assert.True(drawn.Months[1].Quantity > drawn.Months[0].Quantity);
        Assert.Null(drawn.Safety);
    }

    [Fact]
    public void Its_demand_is_that_of_those_it_replaced_too_and_without_any_there_is_nothing_to_try()
    {
        using Sources source = Read();
        MethodTrials flat = ForecastTrials.Of(source, Friday, "flat", "1", new());
        Assert.All(flat.Methods.Where(t => t.Method == DemandForecast.WeightedMean), t => Assert.Equal((28.0, 0.0), (Math.Round(t.FourWeeks, 6), Math.Round(t.Error!.Value, 6))));
        Assert.Equal([31.0, 30], By(source, "flat", DemandForecast.WeightedMean).Months.Select(m => m.Quantity)); // 7 a week, a piece a day

        // Most weeks have no order: the level they stay under is none. It cannot be asked for, and is never put first.
        MethodTrials seldom = ForecastTrials.Of(source, Friday, "seldom", "1", new());
        Assert.Equal(("Steady Demand", 0.0), (seldom.Methods[^1].Method, seldom.Methods[^1].FourWeeks));
        Assert.True(seldom.Methods[0].FourWeeks > 0);
        Assert.Contains("projects no demand", Assert.Throws<ArgumentException>(() => By(source, "seldom", "Steady Demand")).Message);

        MethodTrials lately = ForecastTrials.Of(source, Friday, "lately", "1", new());
        Assert.Equal((0, 0.0), (lately.Cuts, lately.Came));
        Assert.All(lately.Methods, t => Assert.Null(t.Error));
        Assert.Empty(ForecastTrials.Of(source, Friday, "nobody", "1", new()).Methods);
        Assert.Contains("no order history", Assert.Throws<ArgumentException>(() => By(source, "nobody", DemandForecast.Tsb)).Message);
        Assert.Contains("Select a statistical model", Assert.Throws<ArgumentException>(() => By(source, "flat", "a guess")).Message);
        Assert.Equal("Statistical model: Trend", new ForecastBasis(ForecastBasis.ByMethod, Statistic: "Trended Demand").Said);
    }
}

/// <summary>A product nobody ordered yet, at a branch, through the whole chain: worked out, tried, published, ordered, ended.</summary>
public sealed class NewProductTests(MockEnvironment mock) : IClassFixture<MockEnvironment>
{
    /// <summary>This class's own: it changes it.</summary>
    private string Root => mock.Root;

    private sealed record Sold(string ITEMNUM, string Warehouse, string ForecastModel, double Forecast_monthly, double? Statistic_monthly, string? AdjustedWhy);

    [Fact]
    public void It_is_planned_like_another_taken_over_by_its_orders_and_leaves_nothing_behind()
    {
        Assert.True(mock.ExitCode == 0, mock.Output);
        QmsConfig config = QmsConfig.Load(Path.Combine(Root, "qms.toml"));
        PlanLake lake = config.PlanLake!;
        ScenarioStore store = new(config.OverridesPath!);
        ServiceCollection services = new();
        Someone.AtDesk(services, Path.Combine(Root, "lake"), config.OverridesPath!, Path.Combine(Root, "qms.toml"));
        using ServiceProvider provider = services.BuildServiceProvider();
        ScenarioDesk desk = provider.GetRequiredService<ScenarioDesk>();
        DateOnly day = desk.PlanDay()!.Value;

        // One that sells at the branch, and one new in the ERP: kept by both warehouses, ordered by nobody.
        const string item = "NEW1";
        string like;
        SupplyLane lane;
        using (Sources source = new(Stores.Reading(config)))
        {
            lane = source.Network.First();
            HashSet<string> sent = [.. source.WarehouseItems().Where(w => w.Warehouse == lane.FromWarehouse).Select(w => w.ITEMNUM).ToList()];
            like = source.Table(SafetyTable.Name).AsQueryable<ItemSafety>().Where(s => s.Warehouse == lane.ToWarehouse && s.RecommendedServiceLevel != null && s.DynamicSafetyStock > 0).ToList()
                .Select(s => s.ITEMNUM).Where(sent.Contains).Order(StringComparer.Ordinal).First(i => desk.Outlook(i, lane.ToWarehouse).Sum(m => m.Statistic) > 10);
        }
        foreach (string table in new[] { "IIM", "IWI" })
        {
            using DataFrame all = new LakeWarehouse(lake).Read(table), one = all.Filter(Polars.CSharp.Polars.Col("ITEMNUM") == Polars.CSharp.Polars.Lit(like));
            using DataFrame fresh = one.WithColumns(Polars.CSharp.Polars.Lit(item).Alias("ITEMNUM"));
            fresh.WriteIceberg(lake.Location(table), IcebergSaveMode.Append);
        }
        string branch = lane.ToWarehouse, main = lane.FromWarehouse;
        Assert.Contains("is not maintained for warehouse", desk.Case(item, "9").Refusal);

        List<T> Rows<T>(string table, string reference)
        {
            using DataFrame rows = lake.ReadDay(table, day, reference);
            return rows.AsQueryable<T>().ToList();
        }
        Dictionary<string, string> Plan(string reference) => PlanTables.All.Where(t => lake.Has(t.Name) && lake.SnapshotOf(t.Name, reference) != null).ToDictionary(t => t.Name, t =>
        {
            using DataFrame rows = lake.ReadDay(t.Name, day, reference), sorted = rows.Sort([.. t.Key]);
            string file = Path.Combine(Root, "rows.csv");
            sorted.WriteCsv(file);
            // Sums made in parallel differ in their last bits from run to run.
            return Regex.Replace(File.ReadAllText(file), @"-?\d+\.\d{10,}(e-?\d+)?", n => double.Parse(n.Value, CultureInfo.InvariantCulture).ToString("G10", CultureInfo.InvariantCulture));
        });
        // With it in the ERP, which tells its product group's weight too, and nobody's forecast.
        Chain.Run(Chain.Of(config), Stores.Open(config, day), config);
        Dictionary<string, string> before = Plan(PlanLake.Draft);

        // Worked out: twice the other's, with a safety stock over the way from the vendor, not only the truck's.
        ForecastCase asked = desk.Case(item, branch);
        Assert.True(asked.New);
        Assert.Contains(asked.Checks, c => c.Contains($"by warehouse {main}"));
        DateOnly from = new DateOnly(day.Year, day.Month, 1).AddMonths(1), to = from.AddMonths(5);
        ForecastBasis basis = new(ForecastBasis.Like, like, branch, 2);
        (ForecastDraft? draft, string? refusal) = desk.Draft(item, branch, from, to, basis);
        Assert.True(refusal == null, refusal);
        MonthOutlook whole = desk.Outlook(like, branch).First(m => m.Whole && m.Month >= from); // one the plan has every day of
        Assert.Equal(2 * whole.Statistic, draft!.Months.Single(m => m.Month == whole.Month).Quantity, 0.05);
        Assert.True(draft.Safety > 0, draft.SafetyWhy);
        (ForecastDraft? single, _) = desk.Draft(item, branch, from, to, basis with { Ratio = 1 });
        Assert.Equal(single!.Safety!.Value * 2, draft.Safety!.Value, 0.011);
        Assert.Null(desk.Draft(like, branch, from, to, basis with { ITEMNUM = like }).Draft!.Safety); // it has its own
        (MethodTrials? trials, string? untold) = desk.Trials(like, branch);
        Assert.True(untold == null, untold);
        // By the method in the plan, what the plan says.
        string used = Assert.Single(trials!.Methods, t => t.InUse).Method;
        Assert.Equal(whole.Statistic, desk.Draft(like, branch, from, to, new(ForecastBasis.ByMethod, Statistic: used)).Draft!.Months.Single(m => m.Month == whole.Month).Quantity, 0.05);
        Assert.Empty(desk.Trials(item, branch).Trials!.Methods);
        Assert.Contains("never been ordered there", desk.Draft(item, branch, from, to, basis with { ITEMNUM = item }).Refusal);

        Scenario launch = store.Create("launch", null, "planner");
        Assert.Null(desk.Set(Someone.Admin, launch.Id, new NewForecast(item, branch, draft.Months, basis, draft.Safety, "new_product", null)));
        ScenarioRuns.Run(config, lake, store, launch.Id, "planner");
        string tried = store.Find("launch")!.Branch;
        Assert.Equal([main, branch], Rows<DemandClass>(DemandTypeTable.Name, tried).Where(c => c.ITEMNUM == item && c.DemandType == NewProducts.Type).Select(c => c.Warehouse).Order());
        Sold planned = Rows<Sold>(ForecastTable.Name, tried).Single(f => f.ITEMNUM == item && f.Warehouse == branch);
        Assert.True(planned.Forecast_monthly > 0);
        Assert.Equal((0.0, "scenario 'launch': New product"), (planned.Statistic_monthly!.Value, planned.AdjustedWhy));
        Assert.Equal(draft.Safety, Rows<ItemSafety>(SafetyTable.Name, tried).Single(s => s.ITEMNUM == item && s.Warehouse == branch).FinalSafetyStock);
        // The branch is sent it, and who sends it buys it.
        Assert.Contains(Rows<PlannedTransfer>(Transfers.Name, tried), t => t.ITEMNUM == item && t.ToWarehouse == branch);
        Assert.Contains(Rows<SmartOrder>(MrpTable.Name, tried), o => o.ITEMNUM == item && o.Warehouse == main && o.OrderQty > 0);
        // Nobody else's forecast or safety stock moved.
        static string Others(string csv, string item) => string.Join('\n', csv.Split('\n').Where(l => !l.Contains(item)));
        Dictionary<string, string> trial = Plan(tried);
        Assert.All(new[] { DemandTypeTable.Name, ForecastTable.Name, SafetyTable.Name }, t => Assert.Equal(Others(before[t], item), Others(trial[t], item)));

        // In production it holds; once ordered, the order's class counts, and forecast and safety stock stay the planner's.
        ForecastAdjustment[] standing = [.. store.Forecasts(launch.Id)];
        LakeWarehouse warehouse = new(lake);
        LakeStore Store(string at, params ForecastAdjustment[] adjustments) => new(lake, new FirstOrder(warehouse, at == "ordered" ? item : null, branch, day), day, at)
        {
            ForecastAdjustments = adjustments, Planners = Stores.Planners(config), Inactive = Stores.Inactive(config), DemandDate = config.DemandDate,
        };
        LakeStore ordered = Store("ordered", standing);
        Chain.Run([.. Chain.Of(config).Take(4)], ordered, config);
        Assert.Equal("New Item", Rows<DemandClass>(DemandTypeTable.Name, "ordered").Single(c => c.ITEMNUM == item && c.Warehouse == branch).DemandType);
        Sold sold = Rows<Sold>(ForecastTable.Name, "ordered").Single(f => f.ITEMNUM == item && f.Warehouse == branch);
        Assert.Equal((planned.Forecast_monthly, 0.0), (sold.Forecast_monthly, sold.Statistic_monthly!.Value));
        Assert.Equal(draft.Safety, Rows<ItemSafety>(SafetyTable.Name, "ordered").Single(s => s.ITEMNUM == item && s.Warehouse == branch).FinalSafetyStock);

        // Over, on the branch that has it: the plan is the one before, to the last row.
        Chain.Run(Chain.Of(config), Store(tried), config);
        Dictionary<string, string> after = Plan(tried);
        Assert.Equal(before.Keys.Order(), after.Keys.Order());
        Assert.All(before.Keys, t => Assert.True(before[t] == after[t], $"{t} differs"));

        // Published, without a safety stock, as the command line enters it: its score is a new product's all the same, and the other's is not.
        foreach (PlanTable t in PlanTables.All.Where(t => lake.Has(t.Name))) lake.Discard(t.Name); // the baseline, in the draft
        Scenario byHand = store.Create("by hand", null, "planner");
        foreach (string i in new[] { item, like }) store.SetForecast(byHand.Id, i, branch, from, from, 5, null, "planner", "project", lake);
        ScenarioRuns.Run(config, lake, store, byHand.Id, "planner");
        ScenarioRuns.Publish(config, lake, store, byHand.Id, 30, "planner");
        ProductionOverrides production = provider.GetRequiredService<ProductionOverrides>();
        using Sources later = new(Stores.Reading(config));
        ILookup<long, ScoredMonth> scored = ForecastScores.Of(lake, later, production.Forecasts(), from.AddMonths(1));
        ForecastScore Score(string i) => new([.. scored[production.Forecasts().Single(f => f.Forecast.ITEMNUM == i).Id]]);
        Assert.Equal((ForecastVerdict.New, 0.0), (Score(item).Verdict, Assert.Single(Score(item).Months).Statistic));
        Assert.False(Score(like).New);
        Assert.True(Assert.Single(Score(like).Compared).Statistic > 0);
    }

    /// <summary>The warehouse with one order more: the first of an item.</summary>
    private sealed class FirstOrder(LakeWarehouse warehouse, string? item, string at, DateOnly day) : ITableStore
    {
        public DataFrame Read(string table, params string[] columns)
        {
            DataFrame rows = warehouse.Read(table, columns);
            if (table != "DEMANDHISTORY_RAW" || item == null) return rows;
            using (rows)
            using (DataFrame one = rows.Head(1))
            using (DataFrame first = one.WithColumns([.. new (string, Expr)[]
                {
                    ("LORD", Polars.CSharp.Polars.Lit("FIRST")), ("ITEMNUM", Polars.CSharp.Polars.Lit(item)), ("Warehouse", Polars.CSharp.Polars.Lit(at)), ("LODTE", Polars.CSharp.Polars.Lit(day)),
                    ("LRDTE", Polars.CSharp.Polars.Lit(day)), ("LQORD", Polars.CSharp.Polars.Lit(3.0)),
                }.Where(c => rows.Columns.Contains(c.Item1)).Select(c => (IntoExprColumn)c.Item2.Alias(c.Item1))]))
                return DataFrame.Concat([rows, first]);
        }

        public void Step(Action work) => work();
        public TableReplacement Replace(string table, DataFrame rows, DeltaRules rules) => throw new NotSupportedException();
        public TableDelta Update(string table, DataFrame incoming, DeltaRules rules, DateTime changedAt, string changeReason, string? logTable = null) => throw new NotSupportedException();
        public void Overwrite(string table, DataFrame rows) => throw new NotSupportedException();
    }
}
