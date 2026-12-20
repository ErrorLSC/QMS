using System.Net;
using System.Net.Http.Headers;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Microsoft.AspNetCore.Mvc.Testing;
using Polars.CSharp;
using QMS.Core.Demand;
using QMS.Core.Planning;
using QMS.Core.Eta;
using Polars.CSharp.Linq;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class PlansApiTests : IDisposable
{
    private sealed record Line(string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, long OrderQty, DateOnly ArrivalDate, double? Freight);

    private static readonly DateOnly Monday = new(2025, 7, 14), Friday = new(2025, 7, 18);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-api-{Guid.NewGuid():N}");
    private readonly WebApplicationFactory<Program> _factory;

    public PlansApiTests()
    {
        _factory = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", _root).UseSetting("Qms:Overrides", Path.Combine(_root, "overrides.db")));
    }

    public void Dispose()
    {
        _factory.Dispose();
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    private void Plan(DateOnly day, Line[] lines)
    {
        using DataFrame rows = DataFrame.From<Line>(lines);
        new PlanLake(_root).Write(MrpTable.Name, rows, day);
    }

    private static List<RecordBatch> Batches(byte[] body)
    {
        using ArrowStreamReader reader = new(new MemoryStream(body));
        List<RecordBatch> batches = [];
        while (reader.ReadNextRecordBatch() is RecordBatch batch) batches.Add(batch);
        return batches;
    }

    [Fact]
    public async Task A_days_plan_comes_as_an_Arrow_stream_other_readers_read()
    {
        Plan(Monday, [new("a", "1", "v", "Vessel", 3, new(2025, 9, 1), 120.5)]);
        Plan(Friday, [new("a", "1", "v", "Air", 2, new(2025, 7, 30), null), new("b", "1", "v", "Vessel", 5, new(2025, 9, 5), 80)]);
        HttpClient client = _factory.Asking(Path.Combine(_root, "overrides.db"));

        HttpResponseMessage response = await client.GetAsync("/api/plans/smart_mrp_orders?day=2025-07-18");

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("application/vnd.apache.arrow.stream", response.Content.Headers.ContentType?.MediaType);
        byte[] body = await response.Content.ReadAsByteArrayAsync();
        List<RecordBatch> batches = Batches(body);
        Schema schema = batches[0].Schema;
        // Read by Apache Arrow's own reader: strings as views; dates as days; integers as 64 bits.
        Assert.Equal(ArrowTypeId.StringView, schema.GetFieldByName("ITEMNUM").DataType.TypeId);
        Assert.Equal(ArrowTypeId.Date32, schema.GetFieldByName("ArrivalDate").DataType.TypeId);
        Assert.Equal(ArrowTypeId.Date32, schema.GetFieldByName(PlanLake.Day).DataType.TypeId);
        Assert.Equal(ArrowTypeId.Int64, schema.GetFieldByName("OrderQty").DataType.TypeId);
        Assert.Equal(ArrowTypeId.Double, schema.GetFieldByName("Freight").DataType.TypeId);
        Assert.Equal(2, batches.Sum(b => b.Length));

        // The same frame by Polars.NET, every value.
        using DataFrame read = DataFrame.ReadIpcStream(body);
        Assert.Equal(["a Air 2", "b Vessel 5"],
            Enumerable.Range(0, (int)read.Height).Select(i => $"{read.GetValue<string>(i, "ITEMNUM")} {read.GetValue<string>(i, "TransportMode")} {read.GetValue<long>(i, "OrderQty")}").Order());
    }

    [Fact]
    public async Task The_return_to_forecast_is_served_for_sales()
    {
        using (DataFrame rows = DataFrame.From<RtfWeek>([new("a", "1", new(2025, 7, 21), 1, 7, 5, 2, 7, 6, 0, 0, 0, 1, new(2025, 7, 28), 0, 6, 1, 10)]))
            new PlanLake(_root).Write(ReturnToForecast.Name, rows, Friday);

        HttpResponseMessage response = await _factory.Asking(Path.Combine(_root, "overrides.db")).GetAsync("/api/plans/return_to_forecast?day=2025-07-18");

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        using DataFrame read = DataFrame.ReadIpcStream(await response.Content.ReadAsByteArrayAsync());
        RtfWeek week = Assert.Single(read.Drop(PlanLake.Day).AsQueryable<RtfWeek>().ToList());
        Assert.Equal((new DateOnly(2025, 7, 21), 6.0, 1.0), (week.WeekStart, week.Rtf, week.Gap));
    }

    [Fact]
    public async Task A_version_already_had_is_not_sent_again()
    {
        Plan(Friday, [new("a", "1", "v", "Air", 2, new(2025, 7, 30), null)]);
        HttpClient client = _factory.Asking(Path.Combine(_root, "overrides.db"));

        HttpResponseMessage first = await client.GetAsync("/api/plans/SMART_MRP_ORDERS?day=2025-07-18");
        EntityTagHeaderValue etag = first.Headers.ETag!;
        HttpRequestMessage again = new(HttpMethod.Get, "/api/plans/SMART_MRP_ORDERS?day=2025-07-18");
        again.Headers.IfNoneMatch.Add(etag);
        HttpResponseMessage second = await client.SendAsync(again);

        Assert.Equal(HttpStatusCode.NotModified, second.StatusCode);
        // Planned again: a new snapshot, a new version.
        Plan(Friday, [new("a", "1", "v", "Air", 3, new(2025, 7, 30), null)]);
        HttpRequestMessage third = new(HttpMethod.Get, "/api/plans/SMART_MRP_ORDERS?day=2025-07-18");
        third.Headers.IfNoneMatch.Add(etag);
        Assert.Equal(HttpStatusCode.OK, (await client.SendAsync(third)).StatusCode);
    }

    [Fact]
    public async Task Every_day_a_tag_and_the_compressed_stream_read_the_same()
    {
        Plan(Monday, [new("a", "1", "v", "Vessel", 3, new(2025, 9, 1), 120.5)]);
        Plan(Friday, [new("b", "1", "v", "Vessel", 5, new(2025, 9, 5), 80)]);
        HttpClient client = _factory.Asking(Path.Combine(_root, "overrides.db"));

        Assert.Equal(2, Batches(await client.GetByteArrayAsync("/api/plans/smart_mrp_orders")).Sum(b => b.Length));
        Assert.Equal(1, Batches(await client.GetByteArrayAsync("/api/plans/smart_mrp_orders?ref=plan-2025-07-14")).Sum(b => b.Length));

        HttpRequestMessage zipped = new(HttpMethod.Get, "/api/plans/smart_mrp_orders");
        zipped.Headers.AcceptEncoding.Add(new StringWithQualityHeaderValue("gzip"));
        HttpResponseMessage response = await client.SendAsync(zipped);
        Assert.Contains("gzip", response.Content.Headers.ContentEncoding);
        using var unzipped = new System.IO.Compression.GZipStream(await response.Content.ReadAsStreamAsync(), System.IO.Compression.CompressionMode.Decompress);
        using MemoryStream body = new();
        await unzipped.CopyToAsync(body);
        Assert.Equal(2, Batches(body.ToArray()).Sum(b => b.Length));
    }

    [Theory]
    [InlineData("/api/plans/NO_SUCH_TABLE", HttpStatusCode.NotFound)]
    [InlineData("/api/plans/..%2F..%2Fetc", HttpStatusCode.NotFound)]
    [InlineData("/api/plans/item_safety", HttpStatusCode.NotFound)] // kept by the lake, not written yet
    [InlineData("/api/plans/smart_mrp_orders?ref=../x", HttpStatusCode.BadRequest)]
    [InlineData("/api/plans/smart_mrp_orders?ref=plan-2024-01-01", HttpStatusCode.NotFound)]
    [InlineData("/api/plans/smart_mrp_orders?ref=draft", HttpStatusCode.NotFound)]
    [InlineData("/api/plans/smart_mrp_orders?ref=scenario-7", HttpStatusCode.NotFound)] // no such run
    [InlineData("/api/plans/smart_mrp_orders?ref=scenario-x", HttpStatusCode.BadRequest)]
    public async Task What_the_lake_does_not_have_is_refused(string url, HttpStatusCode status)
    {
        Plan(Friday, [new("a", "1", "v", "Air", 2, new(2025, 7, 30), null)]);

        HttpResponseMessage response = await _factory.Asking(Path.Combine(_root, "overrides.db")).GetAsync(url);

        Assert.Equal(status, response.StatusCode);
    }

    [Fact]
    public async Task Under_review_nothing_is_published_until_it_is()
    {
        using (DataFrame rows = DataFrame.From<Line>([new("a", "1", "v", "Air", 2, new(2025, 7, 30), null)]))
            new PlanLake(_root, review: true).Write(MrpTable.Name, rows, Friday);
        HttpClient client = _factory.Asking(Path.Combine(_root, "overrides.db"));

        Assert.Equal(0, Batches(await client.GetByteArrayAsync("/api/plans/smart_mrp_orders")).Sum(b => b.Length));
        Assert.Equal(1, Batches(await client.GetByteArrayAsync("/api/plans/smart_mrp_orders?ref=draft")).Sum(b => b.Length));
    }

    private void Inventory(DateOnly day)
    {
        using DataFrame calendar = PlanCalendar.Of(day, 3);
        ForecastWeek[] forecast = [.. Enumerable.Range(1, 3).Select(step => new ForecastWeek("a", "1", "Steady Demand", step, 7))];
        using DataFrame moves = InventoryPlan.Of(System.Array.Empty<EtaRow>().AsPolarsQueryable(), forecast.AsPolarsQueryable(), calendar.AsQueryable<CalendarDay>(), day).ToDataFrame();
        PlanLake lake = new(_root);
        lake.Write(PlanCalendar.Name, calendar, day);
        lake.Write(InventoryPlan.Name, moves, day);
    }

    private sealed record Shown(string Granularity, DateOnly BucketStart, DateOnly BucketEnd, bool Incomplete, double QtyChange);

    [Fact]
    public async Task The_inventory_plan_is_shown_by_the_bucket_asked()
    {
        Inventory(Friday);
        HttpClient client = _factory.Asking(Path.Combine(_root, "overrides.db"));

        async Task<string[]> Show(string bucket)
        {
            HttpResponseMessage response = await client.GetAsync($"/api/plans/inventory_plan?day=2025-07-18&bucket={bucket}");
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            using DataFrame rows = DataFrame.ReadIpcStream(await response.Content.ReadAsByteArrayAsync());
            return [.. rows.AsQueryable<Shown>().ToList().Select(r => FormattableString.Invariant($"{r.BucketStart:MM-dd} {r.BucketEnd:MM-dd} {r.Incomplete} {r.QtyChange}"))];
        }

        // Three weeks from 21 July, the second cut by July's end.
        Assert.Equal(["07-21 07-27 False -7", "07-28 07-31 False -4", "08-01 08-03 False -3", "08-04 08-10 False -7"], await Show("partial-week"));
        Assert.Equal(["07-21 07-27 False -7", "07-28 08-03 False -7", "08-04 08-10 False -7"], await Show("week"));
        Assert.Equal(["07-01 07-31 True -11", "08-01 08-31 True -10"], await Show("month"));
    }

    [Theory]
    [InlineData("/api/plans/inventory_plan?day=2025-07-18&bucket=quarter", HttpStatusCode.BadRequest)]
    [InlineData("/api/plans/inventory_plan?bucket=week", HttpStatusCode.BadRequest)]
    [InlineData("/api/plans/smart_mrp_orders?day=2025-07-18&bucket=week", HttpStatusCode.BadRequest)]
    [InlineData("/api/plans/inventory_plan?day=2025-07-11&bucket=week", HttpStatusCode.Conflict)] // a day without a calendar
    public async Task A_bucket_is_asked_of_one_days_inventory_plan(string url, HttpStatusCode status)
    {
        Inventory(Friday);
        using (DataFrame none = DataFrame.From<InventoryMove>([new("a", "1", new(2025, 7, 7), new(2025, 7, 13), InventoryPlan.Inbound, 1)]))
            new PlanLake(_root).Write(InventoryPlan.Name, none, new(2025, 7, 11));

        Assert.Equal(status, (await _factory.Asking(Path.Combine(_root, "overrides.db")).GetAsync(url)).StatusCode);
    }
}
