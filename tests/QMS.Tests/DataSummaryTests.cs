using System.Net.Http.Json;
using Bunit;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Network;
using QMS.Core.Runs;
using QMS.Core.Storage;
using QMS.Mock;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>What becomes of an order record.</summary>
public sealed class OrderRecordsTests
{
    private static readonly DateOnly July = new(2025, 7, 10), June = new(2025, 6, 30);

    private static readonly OrderRecord[] Records =
    [
        new("1", "1", "a", "1", July, 5, "REP", 0, null, "c"), // changed since: once as it was...
        new("1", "1", "a", "1", July, 7, "REP", 1, new(2025, 7, 11), "c"),
        new("1", "1", "a", "1", July, 8, "REP", 1, new(2025, 7, 12), "c"), // ...and as it is
        new("2", "1", "k", "1", July, -3, "ASX", 0, null, "c"), // a kit received
        new("2", "2", "a", "1", July, 2, "ASX", 0, null, "c"), // what went into it
        new("3", "1", "a", "1", June, 10, null, 0, null, "BRANCH"),
        new("4", "1", "a", "2", June, -1, "REP", 0, null, null), // a return
    ];

    private static IQueryable<JudgedRecord> Judged() => OrderRecords.Judged(Records.AsPolarsQueryable(), new[] { new Customer("BRANCH", "N") }.AsPolarsQueryable());

    [Fact]
    public void Each_is_demand_or_left_out_for_one_reason()
    {
        IQueryable<RecordTotal> totals = OrderRecords.Totals(Judged());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", totals.Explain());
        Assert.Equal([new(OrderRecords.Assembly, 1, -3), new(OrderRecords.Demand, 3, 9), new(OrderRecords.Superseded, 2, 12), new RecordTotal(OrderRecords.Transfer, 1, 10)], totals.ToList());
    }

    [Fact]
    public void A_month_has_each_line_once_demand_or_not()
    {
        IQueryable<MonthCount> months = OrderRecords.Months(Judged());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", months.Explain());
        Assert.Equal([new(2025, 6, "1", 1, 10), new(2025, 6, "2", 1, -1), new MonthCount(2025, 7, "1", 3, 7)], months.ToList().OrderBy(m => (m.Month, m.Warehouse)));
    }

    [Fact]
    public void A_table_may_lack_as_much_as_is_allowed_and_no_more()
    {
        static bool Lost(double allowed, long before, long now) => new TableCheck("IWI", "", now, now, now, before, allowed).Lost;
        Assert.Equal((true, false, false), (Lost(1, 1000, 980), Lost(1, 1000, 990), Lost(1, 1000, 1010)));
        Assert.Equal((true, false), (Lost(0, 1000, 999), Lost(0, 1000, 1000)));
        Assert.False(new TableCheck("IWI", "", 10, 10, 9, null, 1).Agrees);
        Assert.Null(new TableCheck("IWI", "", null, null, 9, null, 1).Agrees);
    }
}

/// <summary>The data summary of an environment the command imported, then of one that lost most of its orders.</summary>
public sealed class DataSummaryTests(MockEnvironment mock) : IClassFixture<MockEnvironment>, IDisposable
{
    private readonly BunitContext _page = new();

    private sealed class Clock : TimeProvider
    {
        public DateOnly Day { get; set; }

        public override DateTimeOffset GetUtcNow() => new(Day.ToDateTime(new TimeOnly(12, 0)), TimeSpan.Zero);

        public override TimeZoneInfo LocalTimeZone => TimeZoneInfo.Utc;
    }

    private string Lake => Path.Combine(mock.Root, "lake");
    private string Overrides => Path.Combine(mock.Root, "overrides.db");
    private string Settings => Path.Combine(mock.Root, "qms.toml");

    public void Dispose() => _page.Dispose();

    [Fact]
    public async Task What_was_imported_is_held_against_its_source_and_the_import_before()
    {
        Assert.True(mock.ExitCode == 0, mock.Output);
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        Someone.AtDesk(_page.Services, Lake, Overrides, Settings, () => Someone.Viewer);
        Clock clock = new() { Day = MockSettings.Default.AsOf.AddDays(2) };
        _page.Services.AddSingleton<TimeProvider>(clock);
        DataSummaryDesk desk = _page.Services.GetRequiredService<DataSummaryDesk>();
        string database = Path.Combine(mock.Root, MockDatabase.Database);
        PlanLake lake = new(Lake);

        DataSummary first = desk.Open();
        Assert.Equal(MockDatabase.Database, first.Import!.Source);
        Assert.Null(first.Before);
        Assert.All(first.Tables, t => Assert.True(t.Agrees, t.Table));
        Assert.Equal((true, 2), (first.Sound, first.DaysOld));
        clock.Day = MockSettings.Default.AsOf.AddDays(8);
        Assert.Equal((false, 8), (desk.Open() is var old && old.Sound, old.DaysOld)); // whole, and out of date
        clock.Day = MockSettings.Default.AsOf;
        Assert.Equal(MockSettings.Default.AsOf, first.Reach.Single(r => r.Content == "Customer orders").Latest);

        // Demand is what the plan counts; every record has its place; the totals are the source's.
        using (Sources sources = new(new LakeStore(lake, new LakeWarehouse(lake), DateOnly.MaxValue)))
            Assert.Equal(sources.CustomerOrders().Count(), first.Records.Single(r => r.Reason == OrderRecords.Demand).Records);
        Assert.Equal(first.Tables.Single(t => t.Table == "DEMANDHISTORY_RAW").Source, first.Records.Sum(r => r.Records));
        using (Microsoft.Data.Sqlite.SqliteConnection source = new($"Data Source={database};Pooling=False"))
        {
            source.Open();
            double Sum(string sql) { using var c = source.CreateCommand(); c.CommandText = sql; return Convert.ToDouble(c.ExecuteScalar()); }
            Assert.Equal(Sum("SELECT SUM(LQORD) FROM DEMANDHISTORY_RAW"), first.Records.Sum(r => r.Pieces), 6);
            Assert.Equal(Sum("SELECT SUM(QTYOH) FROM STKOH_IWI_AVAIL"), first.Stock.Sum(s => s.Pieces), 6);
            Assert.Equal(Sum("SELECT SUM(ReceivedQty) FROM PO_DELIVERY_HISTORY_RAW WHERE ActualDeliveryDate LIKE '2026-11%'"), first.Months.Where(m => m.Month == new DateOnly(2026, 11, 1)).Sum(m => m.ReceivedPieces), 6);
        }
        IRenderedComponent<DataSummaryPage> page = _page.Render<DataSummaryPage>();
        page.WaitForAssertion(() => Assert.Contains("The data are complete and up to date", page.Markup), TimeSpan.FromSeconds(30));
        Assert.Contains("no earlier import is recorded", page.Markup);
        Assert.Equal(DataSummaryDesk.MonthsShown, page.FindAll("[aria-label='Monthly totals'] tbody tr").Count);

        // An item excluded: its records are put aside, none is lost.
        RecordTotal demand = first.Records.Single(r => r.Reason == OrderRecords.Demand);
        string item;
        using (DataFrame orders = new LakeWarehouse(lake).Read("DEMANDHISTORY_RAW", "ITEMNUM")) item = orders.GetValue<string>(0, "ITEMNUM")!;
        new InactiveItems(Overrides).Set([item], null, "test", "test");
        DataSummary less = desk.Open();
        Assert.True(less.Records.Single(r => r.Reason == OrderRecords.Excluded).Records > 0);
        Assert.Equal(first.Records.Sum(r => r.Records), less.Records.Sum(r => r.Records));
        Assert.True(less.Records.Single(r => r.Reason == OrderRecords.Demand).Records < demand.Records);
        Assert.Equal(first.Months, less.Months); // the ERP's report has them still

        // The next import lost seven order lines in ten.
        using (Microsoft.Data.Sqlite.SqliteConnection source = new($"Data Source={database};Pooling=False"))
        {
            source.Open();
            OverridesFile.Execute(source, "DELETE FROM DEMANDHISTORY_RAW WHERE (rowid * 2654435761) % 10 < 7");
        }
        File.SetLastWriteTimeUtc(database, first.Import.SourceWritten.AddMinutes(5));
        Assert.Equal((false, true), (desk.Open() is var waiting && waiting.Sound, waiting.NewerSource != null)); // written since the import read it
        WarehouseImport.Run(lake, database, Overrides, "bo");
        DataSummary lost = desk.Open();
        Assert.Null(lost.NewerSource);
        Assert.Equal(("bo", first.Import.Id), (lost.Import!.By, lost.Before!.Id));
        TableCheck gone = Assert.Single(lost.Tables, t => t.Lost);
        Assert.Equal(("DEMANDHISTORY_RAW", true), (gone.Table, gone.Agrees)); // as the source has it, which is the trouble
        Assert.NotEmpty(lost.Doubts);

        // An administrator says from where it is marked, from the page or by the API; nobody else, and nothing senseless.
        Assert.Equal(DataLimits.Default, lost.Limits);
        Assert.Contains("Required role: Admin", desk.SetLimits(Someone.Manager, new(90, 20, 7)));
        Assert.Contains("less than 100%", desk.SetLimits(Someone.Admin, new(100, 20, 7)));
        Assert.Contains("between 0 and 365", desk.SetLimits(Someone.Admin, new(1, 20, -1)));
        using (BunitContext admin = new())
        {
            admin.JSInterop.Mode = JSRuntimeMode.Loose;
            Someone.AtDesk(admin.Services, Lake, Overrides, Settings, () => Someone.Admin);
            admin.Services.AddSingleton<TimeProvider>(clock);
            IRenderedComponent<DataSummaryPage> form = admin.Render<DataSummaryPage>();
            form.WaitForElement("[aria-label='History tables, % lost']").Input("90");
            form.WaitForElement("[aria-label='Age, days']").Input("3");
            form.Find("form").Submit();
            form.WaitForAssertion(() => Assert.Contains("Limits changed from history tables 1%, other tables 20%, 7 days to history tables 90%, other tables 20%, 3 days", form.Markup));
        }
        DataSummary allowed = desk.Open();
        Assert.Equal(new DataLimits(90, 20, 3), allowed.Limits);
        Assert.DoesNotContain(allowed.Tables, t => t.Lost);
        Assert.Equal(Someone.Admin.Login, Assert.Single(desk.Limits().Changes).By);
        using (WebApplicationFactory<Program> other = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", Lake).UseSetting("Qms:Overrides", Overrides).UseSetting("Qms:Settings", Settings)))
        {
            Assert.Equal(System.Net.HttpStatusCode.Forbidden, (await other.Asking(Overrides, Role.Manager).PutAsJsonAsync("/api/data-summary/limits", new { HistoryLoss = 1 })).StatusCode);
            HttpClient admin = other.Asking(Overrides, Role.Admin);
            Assert.Equal(System.Net.HttpStatusCode.BadRequest, (await admin.PutAsJsonAsync("/api/data-summary/limits", new { StaleDays = 1000 })).StatusCode);
            DataLimits set = (await (await admin.PutAsJsonAsync("/api/data-summary/limits", new { HistoryLoss = 1, StaleDays = 7 })).Content.ReadFromJsonAsync<DataLimits>())!;
            Assert.Equal(DataLimits.Default, set); // the one left out as it was
        }
        Assert.False(lost.Sound);
        IRenderedComponent<DataSummaryPage> alarmed = _page.Render<DataSummaryPage>();
        alarmed.WaitForAssertion(() => Assert.Contains("The data require attention", alarmed.Markup), TimeSpan.FromSeconds(30));
        Assert.Contains("Customer order lines", Assert.Single(alarmed.FindAll("tr.alarm")).TextContent);

        using WebApplicationFactory<Program> api = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", Lake).UseSetting("Qms:Overrides", Overrides).UseSetting("Qms:Settings", Settings));
        DataSummary same = (await api.Asking(Overrides, Role.Viewer).GetFromJsonAsync<DataSummary>("/api/data-summary"))!;
        Assert.Equal(lost.Tables, same.Tables);
        Assert.Equal(lost.Records, same.Records);
    }
}
