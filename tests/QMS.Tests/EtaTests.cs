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

    [Theory]
    [InlineData("DELIVERY DATE CONFIRMED", true)]
    [InlineData("DELIVERY DATE COFIRMED", true)]
    [InlineData("DELIVERY DATE CONFIRMED.", true)]
    [InlineData("ESTIMATED DELIVERY DATE", true)]
    [InlineData("TBC", false)]
    [InlineData("TBC WAITING FOR REPLY", false)]
    [InlineData("[VIRTUAL_TAIL]", false)]
    [InlineData("", false)]
    public void A_confirmation_typed_by_hand_is_one_even_misspelt(string comment, bool confirmed)
    {
        OpenLine line = new("p", "1", "i", "1", "v", 5, 5, 0, new(2025, 5, 1), new(2025, 9, 1), "Air", comment);
        EtaData data = new(
            new[] { line }.AsPolarsQueryable(), Array.Empty<SmartLeadTime>().AsPolarsQueryable(), Array.Empty<BatchProfile>().AsPolarsQueryable(),
            Array.Empty<DeliveryBehavior>().AsPolarsQueryable(), Array.Empty<TransportStats>().AsPolarsQueryable(), Array.Empty<VendorLeadTime>().AsPolarsQueryable(),
            new[] { new WarehouseItem("i", "1", 30, 0) }.AsPolarsQueryable(), Array.Empty<Delivery>().AsPolarsQueryable());

        EtaRow row = Assert.Single(Etas.Of(data, AsOf).ToList());

        Assert.Equal(confirmed ? Etas.Confirmed : Etas.StaticLead, row.ETA_Flag);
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

    [Fact]
    public void Movements_come_in_with_the_etas_and_go_out_with_the_forecast()
    {
        EtaRow Eta(string line, DateOnly date, double quantity) =>
            new("a", "1", "p", line, "v", "Air", quantity, date, Etas.WeekOf(date), Etas.Single, null, "N", null, 0, null, date < new DateOnly(2025, 7, 14) ? "True" : "False");
        EtaRow[] etas = [Eta("1", new(2025, 7, 1), 3), Eta("2", new(2025, 7, 16), 4), Eta("3", new(2025, 7, 22), 5), Eta("4", new(2025, 7, 23), 6)];
        ForecastWeek[] forecast = [new("a", "1", "Steady Demand", 1, 2), new("a", "1", "Steady Demand", 2, 0), new("a", "1", "Steady Demand", 3, null)];

        IQueryable<VirtualTransaction> query = VirtualTransactions.Of(etas.AsPolarsQueryable(), forecast.AsPolarsQueryable(), AsOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());

        // The overdue ETA comes this week with the one due; the forecast's first week is the next; nothing is no movement.
        Assert.Equal(
            ["2025-29W ETAInbound 7", "2025-30W ETAInbound 11", "2025-30W ForecastDemand -2"],
            query.ToList().Select(m => $"{m.YearWeek} {m.StockChangeType} {m.QtyChange}"));
    }

    [Fact]
    public void The_forecast_goes_out_to_the_planning_horizon_and_no_further()
    {
        ForecastWeek[] forecast = [.. Enumerable.Range(1, 4).Select(step => new ForecastWeek("a", "1", "Steady Demand", step, step))];

        List<VirtualTransaction> moves = VirtualTransactions.Of(Array.Empty<EtaRow>().AsPolarsQueryable(), forecast.AsPolarsQueryable(), AsOf, horizon: 2).ToList();

        Assert.Equal(["2025-30W -1", "2025-31W -2"], moves.Select(m => $"{m.YearWeek} {m.QtyChange}"));
    }

    /// <summary>
    /// The ETAs Python stored on the last day of the data, computed again from the open lines and the tables it read. One
    /// line is likely split: Python shipped its first batch on the PO date, as the prepare time it meant to add was never
    /// there; here its two batches come 109 days later and say BatchSimulated. One confirmation is misspelt and counts
    /// here. Days are rounded up where Python cut them down.
    /// </summary>
    [WarehouseFact]
    public void The_stored_etas_come_out_again()
    {
        using DataFrame lines = Warehouse.Table("PO_INTRANSIT_RAW"), smart = Warehouse.Table("ITEM_SMART_LEADTIME");
        using DataFrame profiles = Warehouse.Table("ITEM_BATCH_PROFILE"), behaviors = Warehouse.Table("ITEM_DELIVERY_BEHAVIOR_STATS");
        using DataFrame transport = Warehouse.Table("VENDOR_TRANSPORT_STATS");
        using DataFrame vendorMaster = Warehouse.Table("VENDOR_MASTER"), iwi = Warehouse.Table("IWI");
        using DataFrame vendors = vendorMaster.Select("VendorCode", "TransportMode", "TransportLeadTimeDays");
        using DataFrame items = iwi.Select("ITEMNUM", "Warehouse", "WLEAD", "WSAFE"), deliveries = Warehouse.Table("PO_DELIVERY_HISTORY_RAW");
        using DataFrame stored = Warehouse.Table("PO_ETA_RECOMMENDATION");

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

        // One line is likely split: its two batches come after the prepare time (108 days, and one rounding up).
        List<EtaRow> batched = [.. computed.Where(c => c.ETA_Flag == Etas.Batch)];
        Assert.Equal(2, batched.Count);
        Assert.All(batched, c => Assert.Equal(109, c.ETA_Date.DayNumber - Find(expected, c).ETA_Date.DayNumber));
        // One confirmation is misspelt: the vendor's date, where Python simulated one.
        EtaRow misspelt = Assert.Single(computed, c => c.ETA_Flag == Etas.Confirmed && c.Comment is string comment && !comment.StartsWith("DELIVERY DATE CONFIRMED") && !comment.StartsWith("ESTIMATED"));
        Assert.Equal(Etas.Single, Find(expected, misspelt).ETA_Flag);

        // The rest as Python, but that days are rounded up, not down: a day later or the same, and in a tail a day more for
        // each interval between batches.
        int later = 0;
        List<string> differing = [];
        foreach (EtaRow e in expected.Where(e => !batched.Concat([misspelt]).Any(b => (b.PONUM, b.POLINE) == (e.PONUM, e.POLINE))))
        {
            if (!byKey.TryGetValue((e.ITEMNUM, e.Warehouse, e.PONUM, e.POLINE), out EtaRow? c)) { differing.Add($"{e}\n  gone"); continue; }
            int days = c.ETA_Date.DayNumber - e.ETA_Date.DayNumber;
            if (days > 0) later++;
            if (days < 0 || days > 1 + (c.ETA_Flag.StartsWith(Etas.Tail) ? c.BatchIndex : 0) || c with { ETA_Date = e.ETA_Date, ETA_Week = e.ETA_Week, ETA_Overdue = e.ETA_Overdue } != e) differing.Add($"{e}\n  {c}");
        }
        Assert.True(differing.Count == 0 && computed.Count == expected.Count,
            $"{computed.Count} computed, {expected.Count} stored, {differing.Count} differ:\n" + string.Join("\n", differing.Take(12)));
        Assert.Equal(96, later);

        static EtaRow Find(List<EtaRow> rows, EtaRow row) => rows.Single(e => (e.ITEMNUM, e.Warehouse, e.PONUM, e.POLINE) == (row.ITEMNUM, row.Warehouse, row.PONUM, row.POLINE));
        static string? Text(string? value) => value == "None" ? null : value;
    }
}
