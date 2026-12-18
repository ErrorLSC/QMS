using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.LeadTime;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class LeadTimeTests : IDisposable
{
    private readonly string _folder = Directory.CreateTempSubdirectory("qms-leadtime-").FullName;

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    private static readonly DateOnly AsOf = new(2025, 7, 18);

    private DuckDbAdbc Warehouse()
    {
        string path = Path.Combine(_folder, "warehouse.duckdb");
        SqliteImport.Run(WarehouseFactAttribute.Database, path);
        return new DuckDbAdbc(path);
    }

    private static Delivery Line(string po, string mode, long transport, long prepare = 3, string item = "i", string vendor = "v", int day = 0) =>
        new(po, "1", vendor, "1", item, AsOf.AddDays(day - (int)transport - 10), AsOf.AddDays(day - 10), prepare, transport, mode);

    private static string[] Modes(Delivery[] lines, TransportStats[]? stats = null) =>
        [.. TransportPreferences.Of(lines.AsPolarsQueryable(), (stats ?? []).AsPolarsQueryable(), AsOf).ToList().Select(p => $"{p.TransportMode} {p.Count}")];

    [Fact]
    public void A_delivery_goes_to_the_mode_its_time_fits()
    {
        // Air of 20 days was by sea; sea of 12 days by air; a truck stays a truck, whatever its days.
        Assert.Equal(["Vessel 1"], Modes([Line("a", "Air", 20)]));
        Assert.Equal(["Air 1"], Modes([Line("a", "Vessel", 12)]));
        Assert.Equal(["Truck 1"], Modes([Line("a", "Truck", 30)]));
        Assert.Equal(["Air 2"], Modes([Line("a", "Courier", 3), Line("b", "Air", 5)])); // couriers count as air
    }

    [Fact]
    public void A_short_sea_delivery_goes_to_the_fast_mode_whose_mean_is_nearer()
    {
        // 6 days by sea fits air (mean 7, the middle of 0 to 14) and courier (3.5, of 0 to 7) alike: air is nearer.
        Assert.Equal(["Air 1"], Modes([Line("a", "Vessel", 6)]));
        // 2 days: courier is nearer, and counts as air.
        Assert.Equal(["Air 1"], Modes([Line("a", "Vessel", 2)]));
        // The shipments' own mean counts before the stats: air's is 13 here, courier's 6 by the stats, so 6 days by sea
        // goes to courier (in the transport stats, where couriers stay couriers).
        TransportStats courier = new("v", "Courier", "1", 6, null, null, null, null, null, 1, null, null, AsOf);
        Assert.Equal(
            ["Air 13", "Courier 6"],
            TransportLeadTimes.Of(new[] { Line("a", "Vessel", 6), Line("b", "Air", 13, day: -1) }.AsPolarsQueryable(), new[] { courier }.AsPolarsQueryable(), AsOf)
                .ToList().Select(s => $"{s.TransportMode} {s.MeanTransportLeadTime}"));
    }

    [Fact]
    public void The_smart_lead_time_adds_prepare_and_transport_time_and_says_where_they_came_from()
    {
        TransportPreference[] preferences =
        [
            new("smart", "1", "v", "Air", 1, 1, 1, AsOf, AsOf), new("static", "1", "v", "Vessel", 1, 1, 1, AsOf, AsOf),
            new("bare", "1", "w", "Air", 1, 1, 1, AsOf, AsOf), new("none", "1", "v", "Vessel", 1, 1, 1, AsOf, AsOf),
        ];
        PrepareStats[] prepare =
        [
            new("smart", "v", "1", 4, 2, 3, 5, 9, 4.5, 6, AsOf), new("static", "v", "1", 4, 2, 3, 5, 9, 4.5, 6, AsOf),
            new("bare", "w", "1", 4, 2, 3, 5, 9, 4.5, 6, AsOf),
        ];
        TransportStats[] transport = [new("v", "Air", "1", 6, 8, 7, 7.5, 10, 6.5, 3, null, null, AsOf)];
        VendorLeadTime[] vendors = [new("v", "Vessel", 30)];

        SmartLeadTime[] found = [.. SmartLeadTimes.Of(
            preferences.AsPolarsQueryable(), prepare.AsPolarsQueryable(), transport.AsPolarsQueryable(), vendors.AsPolarsQueryable(), AsOf)];

        Assert.Equal(
            [
                // No transport time at all: left out ("bare").
                new("none", "1", "v", "Vessel", 30, 30, 30, 30, 0, 0, null, 30, null, "FALLBACK_WLEAD", 3, null, AsOf),
                new("smart", "1", "v", "Air", 10, 10, 12.5, 19, 11, 4, 5, 7.5, 3, "SMART", 0, "Y", AsOf),
                new("static", "1", "v", "Vessel", 34, 33, 35, 39, 4.5, 0, 5, 30, 6, "SEMI_SMART_STATIC", 1, null, AsOf),
            ],
            found);
    }

    [Fact]
    public void Freight_charges_go_onto_their_routes_and_a_route_without_stats_gets_a_row_of_its_own()
    {
        TransportStats[] stats =
        [
            new("v", "Air", "1", 6, 1, 6, 6, 8, 6, 3, null, null, AsOf), new("v", "Vessel", "1", 30, 2, 30, 31, 35, 30, 4, null, null, AsOf),
        ];
        FreightFit[] fits =
        [
            new("v", "g", "1", "Air", 1000, 500, 5, 0.5), new("w", "h", "1", "Courier", 200, 900, 3, 0.9),
            new(null, "x", "1", "Air", 1, 1, 3, 1), // a global code without a vendor code: nowhere to go
        ];

        IQueryable<TransportStats> query = LeadTimeTables.WithFreight(stats.AsPolarsQueryable(), fits.AsPolarsQueryable(), AsOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal(
            [
                stats[0] with { CostPerKg = 500, BaseCharge = 1000 },
                stats[1],
                new("w", "Courier", "1", null, null, null, null, null, null, null, 900, 200, AsOf),
            ],
            query.ToList());
    }

    [Fact]
    public void Freight_is_fitted_to_the_shipments_invoiced_up_to_the_day()
    {
        FreightInvoice Invoice(int day, double weight, double freight) =>
            new(AsOf.AddDays(day), "Air", $"s{day}", "g", 1000, FreightCharges.Yen, 900, "1", weight, freight);
        FreightInvoice[] invoices = [Invoice(-3, 10, 200), Invoice(-2, 20, 300), Invoice(-1, 30, 400), Invoice(1, 40, 9000)];

        List<FreightFit> fits = FreightCharges.Of(
            invoices.AsPolarsQueryable(), Array.Empty<CurrencyRate>().AsPolarsQueryable(), new[] { new VendorGlobalCode("v", "g") }.AsPolarsQueryable(), AsOf).ToList();

        // The one invoiced after the day would make it 2 shipments to 4, and another line.
        Assert.Equal([new FreightFit("v", "g", "1", "Air", 100, 10, 3, 1)], fits);
    }

    [Fact]
    public void A_vendors_batches_are_measured_by_the_lines_split()
    {
        // Each delivery of a line has its own number: the line's, then -2, -3 and so on.
        Delivery Batch(string po, string line, int invoiced, double quantity) =>
            new(po, line, "v", "1", "i", AsOf.AddDays(invoiced - 30), AsOf.AddDays(invoiced - 20), 3, 10, "Vessel", quantity, "Y");

        // a came whole (12), b in three batches (2, 2, 8), c in two (6, 2).
        Delivery[] deliveries =
        [
            Batch("a", "1", 0, 12), Batch("b", "1", 0, 2), Batch("b", "1-2", 7, 2), Batch("b", "1-3", 14, 8), Batch("c", "1", 0, 6), Batch("c", "1-2", 10, 2),
        ];

        DeliveryBehavior behavior = Assert.Single(DeliveryBehaviors.Of(deliveries.AsPolarsQueryable(), Array.Empty<TransportStats>().AsPolarsQueryable(), AsOf).ToList());

        Assert.Equal((3L, 2.0 / 3, 2.5), (behavior.TotalPOs, behavior.SplitPO_Rate, behavior.AvgBatchCount_SplitPOs));
        Assert.Equal(32.0 / 6, behavior.TypicalSingleBatchQty, 12); // all received over all batches; Python: (12 + 4 + 4) / 3
        Assert.Equal((8.0 / 12 + 2.0 / 8) / 2, behavior.AvgTailQtyRate, 12); // of the split lines; Python counted a's 1 too
    }

    private static bool Near(double? a, double? b) => a == b || a is double x && b is double y && Math.Abs(x - y) <= 1e-9 * Math.Max(1, Math.Abs(x));

    private static bool Same(TransportStats a, TransportStats b) =>
        (a.VendorCode, a.TransportMode, a.Warehouse) == (b.VendorCode, b.TransportMode, b.Warehouse)
        // Python's freight charge fit wrote the number of its own records over the shipments'.
        && (a.CostPerKg != null || b.CostPerKg != null || a.SampleCount == b.SampleCount)
        && Near(a.MeanTransportLeadTime, b.MeanTransportLeadTime) && Near(a.TransportLeadTimeStd, b.TransportLeadTimeStd)
        && Near(a.ModeTransportLeadTime, b.ModeTransportLeadTime) && Near(a.Q60TransportLeadTime, b.Q60TransportLeadTime)
        && Near(a.Q90TransportLeadTime, b.Q90TransportLeadTime) && Near(a.SmoothedTransportLeadTime, b.SmoothedTransportLeadTime);

    /// <summary>
    /// The transport stats Python stored on the last day of the data, computed again from the deliveries and from
    /// themselves, as Python read the table it wrote. Where a freight charge was fitted (16 rows), Python's fit put the
    /// number of its own records in SampleCount; the shipments' count is not compared there. The stats as they were make
    /// no difference: without them the same comes out.
    /// </summary>
    [WarehouseFact]
    public void The_stored_transport_stats_come_out_again()
    {
        using DuckDbAdbc warehouse = Warehouse();
        using DataFrame deliveries = warehouse.Query("SELECT * FROM PO_DELIVERY_HISTORY_RAW"), stored = warehouse.Query("SELECT * FROM VENDOR_TRANSPORT_STATS");

        IQueryable<TransportStats> query = TransportLeadTimes.Of(deliveries.AsQueryable<Delivery>(), stored.AsQueryable<TransportStats>(), AsOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<TransportStats> computed = query.ToList(), expected = stored.AsQueryable<TransportStats>().ToList();
        Dictionary<(string, string, string), TransportStats> byKey = computed.ToDictionary(s => (s.VendorCode, s.TransportMode, s.Warehouse));

        List<string> differing = [.. expected
            .Where(e => !byKey.TryGetValue((e.VendorCode, e.TransportMode, e.Warehouse), out TransportStats? c) || !Same(e, c))
            .Select(e => $"{e}\n  {byKey.GetValueOrDefault((e.VendorCode, e.TransportMode, e.Warehouse))}")];
        Assert.True(differing.Count == 0 && computed.Count == expected.Count, $"{computed.Count} computed, {expected.Count} stored, {differing.Count} differ:\n" + string.Join("\n", differing.Take(8)));

        // Without the stats as they were, the same.
        List<TransportStats> alone = TransportLeadTimes.Of(deliveries.AsQueryable<Delivery>(), Array.Empty<TransportStats>().AsPolarsQueryable(), AsOf).ToList();
        Assert.Equal(computed.Count, alone.Count);
        Assert.All(computed.Zip(alone), pair => Assert.True(Same(pair.First, pair.Second), $"{pair.First}\n  {pair.Second}"));
    }

    /// <summary>
    /// The prepare stats Python stored on the last day of the data, computed again from the deliveries. Where an item's
    /// last batches share an invoice date, Python's unstable sort ran through them in an order of its own: there the
    /// smoothed time may differ, and nothing else.
    /// </summary>
    [WarehouseFact]
    public void The_stored_prepare_stats_come_out_again()
    {
        using DuckDbAdbc warehouse = Warehouse();
        using DataFrame deliveries = warehouse.Query("SELECT * FROM PO_DELIVERY_HISTORY_RAW"), stored = warehouse.Query("SELECT * FROM ITEM_PREPARE_LT_STATS");

        IQueryable<PrepareStats> query = PrepareLeadTimes.Of(deliveries.AsQueryable<Delivery>(), AsOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<PrepareStats> computed = query.ToList(), expected = stored.AsQueryable<PrepareStats>().ToList();
        Dictionary<(string, string, string), PrepareStats> byKey = computed.ToDictionary(s => (s.ITEMNUM, s.VendorCode, s.Warehouse));

        // The items whose last batches share an invoice date.
        HashSet<(string, string, string)> tied = [.. deliveries.AsQueryable<Delivery>().ToList()
            .Where(d => d.ActualDeliveryDate <= AsOf)
            .GroupBy(d => (d.PONUM, d.POLINE.Trim().Split('-')[0]))
            .Select(g => g.OrderBy(d => d.InvoiceDate).ThenBy(d => d.PONUM, StringComparer.Ordinal).ThenBy(d => d.POLINE.Trim(), StringComparer.Ordinal).Last())
            .GroupBy(d => (d.ITEMNUM, d.VendorCode, d.Warehouse))
            .Where(g => g.GroupBy(d => d.InvoiceDate).Any(day => day.Count() > 1))
            .Select(g => g.Key)];

        List<PrepareStats> latest = [.. expected.Where(e => e.LastUpdated == AsOf)];
        List<string> differing = [.. latest
            .Where(e => !byKey.TryGetValue((e.ITEMNUM, e.VendorCode, e.Warehouse), out PrepareStats? c)
                || !Same(e, c) && (!tied.Contains((e.ITEMNUM, e.VendorCode, e.Warehouse)) || !Same(e, c with { ExpSmoothPrepDays = e.ExpSmoothPrepDays })))
            .Select(e => $"{e}\n  {byKey.GetValueOrDefault((e.ITEMNUM, e.VendorCode, e.Warehouse))}")];
        int older = expected.Count - latest.Count, olderOut = expected.Count(e => e.LastUpdated != AsOf && byKey.ContainsKey((e.ITEMNUM, e.VendorCode, e.Warehouse)));
        Assert.True(differing.Count == 0, $"{computed.Count} computed, {latest.Count} stored last, {older} older ({olderOut} computed), {differing.Count} differ:\n" + string.Join("\n", differing.Take(8)));

        static bool Same(PrepareStats a, PrepareStats b) =>
            a.SampleCount == b.SampleCount && Near(a.MeanPrepDays, b.MeanPrepDays) && Near(a.PrepStd, b.PrepStd) && Near(a.ModePrepDays, b.ModePrepDays)
            && Near(a.Q60PrepDays, b.Q60PrepDays) && Near(a.Q90PrepDays, b.Q90PrepDays) && Near(a.ExpSmoothPrepDays, b.ExpSmoothPrepDays);
    }

    /// <summary>
    /// The transport preferences Python stored on the last day of the data, computed again from the deliveries and the
    /// transport stats it stored that day.
    /// </summary>
    [WarehouseFact]
    public void The_stored_transport_preferences_come_out_again()
    {
        using DuckDbAdbc warehouse = Warehouse();
        using DataFrame deliveries = warehouse.Query("SELECT * FROM PO_DELIVERY_HISTORY_RAW"), stats = warehouse.Query("SELECT * FROM VENDOR_TRANSPORT_STATS");
        using DataFrame stored = warehouse.Query("SELECT * FROM ITEM_TRANSPORT_PREFERENCE");

        IQueryable<TransportPreference> query = TransportPreferences.Of(deliveries.AsQueryable<Delivery>(), stats.AsQueryable<TransportStats>(), AsOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<TransportPreference> computed = query.ToList(), expected = stored.AsQueryable<TransportPreference>().ToList();
        Dictionary<(string, string, string, string), TransportPreference> byKey = computed.ToDictionary(p => (p.ITEMNUM, p.Warehouse, p.VendorCode, p.TransportMode));

        List<TransportPreference> latest = [.. expected.Where(e => e.LastUpdated == AsOf)];
        List<string> differing = [.. latest
            .Where(e => !byKey.TryGetValue((e.ITEMNUM, e.Warehouse, e.VendorCode, e.TransportMode), out TransportPreference? c)
                || c with { Confidence = e.Confidence } != e || !Near(c.Confidence, e.Confidence))
            .Select(e => $"{e}\n  {byKey.GetValueOrDefault((e.ITEMNUM, e.Warehouse, e.VendorCode, e.TransportMode))}")];
        int older = expected.Count - latest.Count;
        Assert.True(differing.Count == 0, $"{computed.Count} computed, {latest.Count} stored last, {older} older, {differing.Count} differ:\n" + string.Join("\n", differing.Take(8)));
    }

    /// <summary>
    /// The smart lead times Python stored on the last day of the data, against these computed from the stored tables.
    /// The stored rows were made from transport and prepare stats of another state of the deliveries, which the tables no
    /// longer hold (in 12 vendor groups their transport means differ, in 61 rows the prepare stats have a batch more), so
    /// only what does not hang on their values is compared: which rows come out, their source and level, and air flag. (Python's analyzer itself, run once on the
    /// stored tables, gave these 3208 rows to the last digit.)
    /// </summary>
    [WarehouseFact]
    public void The_stored_smart_lead_times_come_out_again_as_far_as_their_inputs_are_kept()
    {
        using DuckDbAdbc warehouse = Warehouse();
        using DataFrame stats = warehouse.Query("SELECT * FROM VENDOR_TRANSPORT_STATS");
        using DataFrame preferences = warehouse.Query("SELECT * FROM ITEM_TRANSPORT_PREFERENCE"), prepare = warehouse.Query("SELECT * FROM ITEM_PREPARE_LT_STATS");
        using DataFrame vendors = warehouse.Query("SELECT VendorCode, TransportMode, TransportLeadTimeDays FROM VENDOR_MASTER");
        using DataFrame stored = warehouse.Query("SELECT * FROM ITEM_SMART_LEADTIME");

        IQueryable<SmartLeadTime> query = SmartLeadTimes.Of(
            preferences.AsQueryable<TransportPreference>(), prepare.AsQueryable<PrepareStats>(), stats.AsQueryable<TransportStats>(),
            vendors.AsQueryable<VendorLeadTime>(), AsOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<SmartLeadTime> computed = query.ToList(), expected = stored.AsQueryable<SmartLeadTime>().ToList();
        Dictionary<(string, string, string, string), SmartLeadTime> byKey = computed.ToDictionary(s => (s.ITEMNUM, s.Warehouse, s.VendorCode, s.TransportMode));

        List<SmartLeadTime> latest = [.. expected.Where(e => e.LastUpdated == AsOf)];
        List<string> differing = [.. latest
            .Where(e => !byKey.TryGetValue((e.ITEMNUM, e.Warehouse, e.VendorCode, e.TransportMode), out SmartLeadTime? c)
                || (c.Source, c.TransportFallbackLevel, c.AirFlag) != (e.Source, e.TransportFallbackLevel, e.AirFlag))
            .Select(e => $"{e}\n  {byKey.GetValueOrDefault((e.ITEMNUM, e.Warehouse, e.VendorCode, e.TransportMode))}")];
        Assert.True(differing.Count == 0, $"{computed.Count} computed, {latest.Count} stored last, {differing.Count} differ:\n" + string.Join("\n", differing.Take(8)));
    }

    private static readonly (string Table, string[] Key)[] Tables =
    [
        (LeadTimeTables.Transport, ["VendorCode", "TransportMode", "Warehouse"]), (LeadTimeTables.Prepare, ["ITEMNUM", "VendorCode", "Warehouse"]),
        (LeadTimeTables.Preferences, ["ITEMNUM", "Warehouse", "VendorCode", "TransportMode"]),
        (LeadTimeTables.Behaviors, ["VendorCode", "TransportMode", "Warehouse", "ITEMNUM"]),
        (LeadTimeTables.Profiles, ["VendorCode", "TransportMode", "Warehouse", "ITEMNUM"]),
        (LeadTimeTables.Smart, ["ITEMNUM", "Warehouse", "VendorCode", "TransportMode"]),
    ];

    /// <summary>
    /// A run replaces the rows Python left: those of modes, items and vendors that no longer come out go (117 preferences,
    /// the smart lead times on them; 10 behaviors and their profiles, 2 prepare stats and a preference of items whose
    /// deliveries are no longer in the history), the freight charges stay on their routes, and every row is dated the
    /// as-of day. A second run changes nothing.
    /// </summary>
    [WarehouseFact]
    public void A_run_replaces_the_rows_python_left()
    {
        using DuckDbAdbc warehouse = Warehouse();

        LeadTimeRun first = LeadTimeTables.Update(new DuckDbStore(warehouse), AsOf);
        Assert.Equal(
            [(111L, 0L), (3024, 2), (3092, 117), (3082, 11), (3082, 11), (3092, 118)],
            first.Tables.Select(t => (t.Replaced.Rows, t.Replaced.Removed)));
        Assert.Equal((0L, 16L), (first.Transport.New, first.Transport.Changed)); // the shipments' counts, and the fits that come out better

        // The route whose freight was zero throughout has no fit any more.
        using (DataFrame costs = warehouse.Query($"SELECT count(CostPerKg) AS costs FROM {LeadTimeTables.Transport}"))
            Assert.Equal(15L, costs["costs"][0]);
        foreach (var (table, _) in Tables)
        {
            using DataFrame dates = warehouse.Query($"SELECT DISTINCT LastUpdated FROM {table}");
            Assert.Equal([AsOf], dates.AsQueryable<Dated>().ToList().Select(d => d.LastUpdated));
        }

        LeadTimeRun second = LeadTimeTables.Update(new DuckDbStore(warehouse), AsOf);
        Assert.All(second.Tables, t => Assert.Equal((0L, 0L, 0L), (t.Replaced.New, t.Replaced.Changed, t.Replaced.Removed)));
    }

    private sealed record Dated(DateOnly LastUpdated);

    /// <summary>The tables hang on the deliveries alone: after a run on an earlier day, a run comes out as it does alone.</summary>
    [WarehouseFact]
    public void A_run_does_not_hang_on_earlier_runs()
    {
        using DuckDbAdbc once = Warehouse();
        string path = Path.Combine(_folder, "twice.duckdb");
        File.Copy(Path.Combine(_folder, "warehouse.duckdb"), path);
        using var twice = new DuckDbAdbc(path);

        LeadTimeTables.Update(new DuckDbStore(twice), AsOf.AddDays(-60));
        LeadTimeTables.Update(new DuckDbStore(twice), AsOf);
        LeadTimeTables.Update(new DuckDbStore(once), AsOf);

        foreach (var (table, key) in Tables)
        {
            using DataFrame alone = once.Query($"SELECT * FROM {table}"), after = twice.Query($"SELECT * FROM {table}");
            using TableDelta delta = TableDelta.Between(after, alone, new(key), default, "");
            Assert.True((delta.New.Height, delta.Changed.Height, alone.Height) == (0, 0, after.Height), $"{table}: {delta.New.Height} new, {delta.Changed.Height} changed, {alone.Height} against {after.Height} rows");
        }
    }

    /// <summary>
    /// The delivery behavior Python stored on the last day of the data, computed again from the deliveries. The mean batch
    /// is weighted by batches here and the last batch's share taken over split lines only: where they differ from
    /// Python's, only the lines that were split make them.
    /// </summary>
    [WarehouseFact]
    public void The_stored_delivery_behavior_comes_out_again()
    {
        using DuckDbAdbc warehouse = Warehouse();
        using DataFrame deliveries = warehouse.Query("SELECT * FROM PO_DELIVERY_HISTORY_RAW"), stats = warehouse.Query("SELECT * FROM VENDOR_TRANSPORT_STATS");
        using DataFrame stored = warehouse.Query("SELECT * FROM ITEM_DELIVERY_BEHAVIOR_STATS");

        IQueryable<DeliveryBehavior> query = DeliveryBehaviors.Of(deliveries.AsQueryable<Delivery>(), stats.AsQueryable<TransportStats>(), AsOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<DeliveryBehavior> computed = query.ToList(), expected = stored.AsQueryable<DeliveryBehavior>().ToList();
        Dictionary<(string, string, string, string), DeliveryBehavior> byKey = computed.ToDictionary(b => (b.VendorCode, b.TransportMode, b.Warehouse, b.ITEMNUM));

        List<DeliveryBehavior> latest = [.. expected.Where(e => e.LastUpdated == AsOf)];
        List<string> differing = [.. latest
            .Where(e => !byKey.TryGetValue((e.VendorCode, e.TransportMode, e.Warehouse, e.ITEMNUM), out DeliveryBehavior? c) || !Same(e, c))
            .Select(e => $"{e}\n  {byKey.GetValueOrDefault((e.VendorCode, e.TransportMode, e.Warehouse, e.ITEMNUM))}")];
        Assert.True(differing.Count == 0, $"{computed.Count} computed, {latest.Count} stored last, {expected.Count - latest.Count} older, {differing.Count} differ:\n" + string.Join("\n", differing.Take(8)));

        static bool Same(DeliveryBehavior a, DeliveryBehavior b) =>
            a.TotalPOs == b.TotalPOs && Near(a.SplitPO_Rate, b.SplitPO_Rate) && Near(a.AvgBatchCount_SplitPOs, b.AvgBatchCount_SplitPOs)
            && Near(a.MaxSingleBatchQty, b.MaxSingleBatchQty)
            && Near(a.AvgSpreadDays_SplitPOs, b.AvgSpreadDays_SplitPOs) && Near(a.AvgIntervalBetweenBatches, b.AvgIntervalBetweenBatches)
            // Unsplit, Python's and these agree.
            && (a.SplitPO_Rate > 0 || Near(a.TypicalSingleBatchQty, b.TypicalSingleBatchQty) && Near(a.AvgTailQtyRate, b.AvgTailQtyRate));
    }

    /// <summary>
    /// The batch profiles Python stored on the last day of the data, from the delivery behavior it stored. Two were made
    /// from an earlier state of their behavior, which Python updated after them.
    /// </summary>
    [WarehouseFact]
    public void The_stored_batch_profiles_come_out_again()
    {
        using DuckDbAdbc warehouse = Warehouse();
        using DataFrame behaviors = warehouse.Query("SELECT * FROM ITEM_DELIVERY_BEHAVIOR_STATS"), stored = warehouse.Query("SELECT * FROM ITEM_BATCH_PROFILE");

        IQueryable<BatchProfile> query = DeliveryBehaviors.Profiles(behaviors.AsQueryable<DeliveryBehavior>(), AsOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Dictionary<(string, string, string, string), BatchProfile> byKey = query.ToList().ToDictionary(b => (b.VendorCode, b.TransportMode, b.Warehouse, b.ITEMNUM));
        List<BatchProfile> latest = [.. stored.AsQueryable<BatchProfile>().ToList().Where(e => e.LastUpdated == AsOf)];

        List<string> differing = [.. latest
            .Where(e => !byKey.TryGetValue((e.VendorCode, e.TransportMode, e.Warehouse, e.ITEMNUM), out BatchProfile? c) || !Same(e, c))
            .Select(e => $"{e}\n  {byKey.GetValueOrDefault((e.VendorCode, e.TransportMode, e.Warehouse, e.ITEMNUM))}")];
        Assert.True(differing.Count == 2, $"{latest.Count} stored last, {differing.Count} differ:\n" + string.Join("\n", differing.Take(8)));

        static bool Same(BatchProfile a, BatchProfile b) =>
            (a.IsBatchProne, a.PredictedBatchCount) == (b.IsBatchProne, b.PredictedBatchCount) && Near(a.BatchTriggerQty, b.BatchTriggerQty)
            && Near(a.PredictedBatchQty, b.PredictedBatchQty) && Near(a.PredictedBatchIntervalDays, b.PredictedBatchIntervalDays)
            && Near(a.PredictedTailQtyRate, b.PredictedTailQtyRate);
    }

    /// <summary>
    /// The freight charges Python fitted and stored in the transport stats: the same routes and shipments, and here a fit
    /// as good or better on each. Its optimizer stopped where the error hardly changes along the base charge, tens or
    /// hundreds of yen off, and once (four air shipments) near where it started, with 0.2 % more error. Shipments without
    /// freight or weight, which Python fitted, are left out here: their routes (4) are not compared, and of them the one
    /// with no freight at all has no fit.
    /// </summary>
    [WarehouseFact]
    public void The_stored_freight_charges_are_fitted_as_well_or_better()
    {
        using DuckDbAdbc warehouse = Warehouse();
        using DataFrame invoices = warehouse.Query("SELECT * FROM PO_FREIGHT_CHARGE"), rates = warehouse.Query("SELECT * FROM MULTICURRENCY");
        using DataFrame vendors = warehouse.Query("SELECT DISTINCT VendorCode, GlobalCode FROM VENDOR_MASTER");
        using DataFrame stored = warehouse.Query("SELECT * FROM VENDOR_TRANSPORT_STATS WHERE CostPerKg IS NOT NULL");

        IQueryable<FreightFit> query = FreightCharges.Of(invoices.AsQueryable<FreightInvoice>(), rates.AsQueryable<CurrencyRate>(), vendors.AsQueryable<VendorGlobalCode>(), AsOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<FreightShipment> shipments = FreightCharges.Shipments(invoices.AsQueryable<FreightInvoice>(), rates.AsQueryable<CurrencyRate>(), AsOf).ToList();
        Dictionary<string, string?> globalCodes = vendors.AsQueryable<VendorGlobalCode>().ToList().DistinctBy(v => v.VendorCode).ToDictionary(v => v.VendorCode, v => v.GlobalCode);
        HashSet<(string?, string?, string?)> blank = [.. invoices.AsQueryable<FreightInvoice>().ToList()
            .Where(i => i.FreightCharge <= 0 || i.GrossWeight <= 0).Select(i => ((string?)i.SupplierGlobalCode, i.Warehouse, i.TransportMode))];

        List<FreightFit> all = query.ToList(), fits = [.. all.Where(f => !blank.Contains((f.SupplierGlobalCode, f.Warehouse, f.TransportMode)))];
        List<TransportStats> stats = stored.AsQueryable<TransportStats>().ToList(),
            expected = [.. stats.Where(e => !blank.Contains((globalCodes[e.VendorCode], e.Warehouse, e.TransportMode)))];
        Assert.Equal((4, 3), (stats.Count - expected.Count, all.Count - fits.Count));

        Assert.Equal(
            expected.Select(e => (e.VendorCode, e.TransportMode, e.Warehouse, e.SampleCount)).Order(),
            fits.Select(f => (f.VendorCode!, f.TransportMode, f.Warehouse, (long?)f.SampleCount)).Order());
        int worse = 0;
        foreach (FreightFit fit in fits)
        {
            TransportStats python = expected.Single(e => (e.VendorCode, e.TransportMode, e.Warehouse) == (fit.VendorCode, fit.TransportMode, fit.Warehouse));
            FreightShipment[] route = [.. shipments.Where(s => (s.SupplierGlobalCode, s.Warehouse, s.TransportMode) == (fit.SupplierGlobalCode, fit.Warehouse, fit.TransportMode))];
            double ours = Error(fit.BaseCharge, fit.CostPerKg), theirs = Error(python.BaseCharge!.Value, python.CostPerKg!.Value);
            // Both rounded to cents, which moves a heavy route's error in its eighth digit.
            Assert.True(ours <= theirs * (1 + 1e-7) + 1e-6, $"{fit}: {ours} against {theirs}");
            if (ours < theirs * 0.999) worse++;

            double Error(double baseCharge, double perKg) => route.Sum(s => Math.Pow(s.Freight!.Value - baseCharge - perKg * s.Weight!.Value, 2));
        }
        Assert.Equal(1, worse);
    }
}
