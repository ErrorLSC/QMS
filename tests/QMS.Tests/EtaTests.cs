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

    /// <summary>The ETAs Python stored on the last day of the data, computed again from the open lines and the tables it read.</summary>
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

        List<string> differing = [.. expected
            .Where(e => !byKey.TryGetValue((e.ITEMNUM, e.Warehouse, e.PONUM, e.POLINE), out EtaRow? c) || c != e)
            .Select(e => $"{e}\n  {byKey.GetValueOrDefault((e.ITEMNUM, e.Warehouse, e.PONUM, e.POLINE))}")];
        Assert.True(differing.Count == 0 && computed.Count == expected.Count,
            $"{computed.Count} computed, {expected.Count} stored, {differing.Count} differ:\n" + string.Join("\n", differing.Take(12)));

        static string? Text(string? value) => value == "None" ? null : value;
    }
}
