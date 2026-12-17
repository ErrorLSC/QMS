using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.LeadTime;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class EtaTests : IDisposable
{
    private readonly string _folder = Directory.CreateTempSubdirectory("qms-eta-").FullName;

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    private static readonly DateOnly AsOf = new(2025, 7, 18);

    [Fact]
    public void A_week_is_the_iso_week()
    {
        // 2021-01-01 is in the last week of 2020, its 53rd; 2024-12-30 in the first of 2025.
        Assert.Equal(["2020-53W", "2025-01W", "2025-29W"], new DateOnly[] { new(2021, 1, 1), new(2024, 12, 30), AsOf }.Select(Etas.WeekOf));
    }

    [Fact]
    public void Batches_ship_after_the_prepare_time_in_whole_pieces()
    {
        DateOnly ordered = new(2025, 5, 1);
        OpenLine likely = new("p", "1", "batched", "1", "v", 10, 10, 0, ordered, null, "Vessel", null);
        OpenLine tail = new("p", "2", "tailed", "1", "v", 10, 4, 0, ordered, null, "Vessel", null);
        SmartLeadTime Smart(string item) => new(item, "1", "v", "Vessel", 50, 50, 50, 60, 50, 5, 20, 30, 4, "SMART", 0, null, AsOf);
        EtaData data = new(
            new[] { likely, tail }.AsPolarsQueryable(), new[] { Smart("batched"), Smart("tailed") }.AsPolarsQueryable(),
            new[] { new BatchProfile("v", "Vessel", "1", "batched", "Y", 5, 3, 4, 14, 0.25, AsOf) }.AsPolarsQueryable(),
            Array.Empty<DeliveryBehavior>().AsPolarsQueryable(),
            new[] { new TransportStats("v", "Vessel", "1", 30, 2, 30, 30, 35, 30, 9, null, null, AsOf) }.AsPolarsQueryable(),
            Array.Empty<VendorLeadTime>().AsPolarsQueryable(), Array.Empty<WarehouseItem>().AsPolarsQueryable(), Array.Empty<Delivery>().AsPolarsQueryable());

        List<EtaRow> rows = Etas.Of(data, AsOf).ToList();

        // Three batches of 10, the last a quarter (2.5, to the even 2), the rest shared; the first ships after 20 days of
        // preparing, the others 14 days apart, each 30 days on the way.
        Assert.Equal(
            ["1-1 4 2025-06-20 BatchSimulated N", "1-2 4 2025-07-04 BatchSimulated N", "1-3 2 2025-07-18 BatchSimulated Y",
             // Nothing shipped of the line yet: its rest ships when prepared, not a whole lead time later.
             "2-1 4 2025-06-20 TailBatchSimulated_FB_Default Y"],
            rows.Select(r => $"{r.POLINE} {r.InTransitQty} {r.ETA_Date:yyyy-MM-dd} {r.ETA_Flag} {r.IsFinalBatch}"));
    }

    /// <summary>
    /// The ETAs Python stored on the last day of the data, computed again from the open lines and the tables it read. One
    /// line is likely split: Python shipped its first batch on the PO date, as the prepare time it meant to add was never
    /// there; here its two batches come 108 days later and say BatchSimulated.
    /// </summary>
    [WarehouseFact]
    public void The_stored_etas_come_out_again()
    {
        string path = Path.Combine(_folder, "warehouse.duckdb");
        SqliteImport.Run(WarehouseFactAttribute.Database, path);
        using var warehouse = new DuckDbAdbc(path);
        using DataFrame lines = warehouse.Query("SELECT * FROM PO_INTRANSIT_RAW"), smart = warehouse.Query("SELECT * FROM ITEM_SMART_LEADTIME");
        using DataFrame profiles = warehouse.Query("SELECT * FROM ITEM_BATCH_PROFILE"), behaviors = warehouse.Query("SELECT * FROM ITEM_DELIVERY_BEHAVIOR_STATS");
        using DataFrame transport = warehouse.Query("SELECT * FROM VENDOR_TRANSPORT_STATS");
        using DataFrame vendors = warehouse.Query("SELECT VendorCode, TransportMode, TransportLeadTimeDays FROM VENDOR_MASTER");
        using DataFrame items = warehouse.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE FROM IWI"), deliveries = warehouse.Query("SELECT * FROM PO_DELIVERY_HISTORY_RAW");
        using DataFrame stored = warehouse.Query("SELECT * FROM PO_ETA_RECOMMENDATION");

        EtaData data = new(
            lines.AsQueryable<OpenLine>(), smart.AsQueryable<SmartLeadTime>(), profiles.AsQueryable<BatchProfile>(), behaviors.AsQueryable<DeliveryBehavior>(),
            transport.AsQueryable<TransportStats>(), vendors.AsQueryable<VendorLeadTime>(), items.AsQueryable<WarehouseItem>(), deliveries.AsQueryable<Delivery>());
        IQueryable<EtaRow> query = Etas.Of(data, AsOf);
        Assert.True(query.Explain().StartsWith("[Query Plan - 100% Native Pushdown]"), query.Explain()[..Math.Min(3000, query.Explain().Length)]);
        // Python wrote a missing text as "None".
        List<EtaRow> computed = query.ToList(), expected = [.. stored.AsQueryable<EtaRow>().ToList().Select(e => e with
        {
            Fallback_TransportUsed = Text(e.Fallback_TransportUsed), Fallback_TotalLeadUsed = Text(e.Fallback_TotalLeadUsed),
            Comment = Text(e.Comment), IsFinalBatch = Text(e.IsFinalBatch),
        })];
        Dictionary<(string, string, string, string), EtaRow> byKey = computed.ToDictionary(r => (r.ITEMNUM, r.Warehouse, r.PONUM, r.POLINE));

        List<EtaRow> batched = [.. computed.Where(c => c.ETA_Flag == Etas.Batch)];
        Assert.Equal(2, batched.Count);
        Assert.All(batched, c => Assert.Equal(
            c with { ETA_Flag = Etas.Tail, ETA_Date = c.ETA_Date.AddDays(-108), ETA_Week = Etas.WeekOf(c.ETA_Date.AddDays(-108)), ETA_Overdue = "False" },
            expected.Single(e => (e.ITEMNUM, e.Warehouse, e.PONUM, e.POLINE) == (c.ITEMNUM, c.Warehouse, c.PONUM, c.POLINE)) with { ETA_Overdue = "False" }));

        List<string> differing = [.. expected
            .Where(e => !batched.Any(b => (b.PONUM, b.POLINE) == (e.PONUM, e.POLINE)))
            .Where(e => !byKey.TryGetValue((e.ITEMNUM, e.Warehouse, e.PONUM, e.POLINE), out EtaRow? c) || c != e)
            .Select(e => $"{e}\n  {byKey.GetValueOrDefault((e.ITEMNUM, e.Warehouse, e.PONUM, e.POLINE))}")];
        Assert.True(differing.Count == 0 && computed.Count == expected.Count,
            $"{computed.Count} computed, {expected.Count} stored, {differing.Count} differ:\n" + string.Join("\n", differing.Take(12)));

        static string? Text(string? value) => value == "None" ? null : value;
    }
}
