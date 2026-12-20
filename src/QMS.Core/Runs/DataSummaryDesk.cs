using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.LeadTime;
using QMS.Core.Network;
using QMS.Core.Storage;

namespace QMS.Core.Runs;

/// <summary>A table held against its source and the import before.</summary>
/// <param name="Source">The rows the source database had; null where no import was recorded yet.</param>
/// <param name="Imported">The rows the import read back from the lake.</param>
/// <param name="Now">The rows the lake has now, which the next run reads.</param>
/// <param name="Before">The rows of the import before; null where there was none.</param>
/// <param name="Allowed">The per cent of them it may lack unmarked (<see cref="DataLimits"/>).</param>
public sealed record TableCheck(string Table, string Content, long? Source, long? Imported, long Now, long? Before, double Allowed)
{
    /// <summary>The source's rows are the lake's, then and now; null where nothing was recorded.</summary>
    public bool? Agrees => Source is long s ? s == Imported && s == Now : null;

    public long? Change => Now - Before;

    /// <summary>More rows fewer than before than is allowed.</summary>
    public bool Lost => Before is long b and > 0 && (b - Now) * 100.0 > Allowed * b;
}

/// <summary>How far some data go.</summary>
/// <param name="Latest">The newest day in them; null where the ERP gives none.</param>
/// <param name="Behind">Days behind the newest of all the data.</param>
/// <param name="Allowed">The days it may be behind unmarked (<see cref="DataLimits"/>).</param>
public sealed record DataReach(string Content, string Table, DateOnly? Latest, int? Behind, int Allowed)
{
    public bool Late => Behind > Allowed;
}

/// <summary>A month at a warehouse as an ERP report has it: the order lines placed, each once as it is now, and the goods received.</summary>
public sealed record MonthTotal(DateOnly Month, string Warehouse, long OrderLines, double OrderPieces, long Receipts, double ReceivedPieces);

/// <summary>A warehouse's stock, and what is still to come on purchase orders.</summary>
public sealed record StockTotal(string Warehouse, long Items, double Pieces, double Value, long OpenLines, double OpenPieces);

/// <summary>Order records by what becomes of them: demand (<see cref="OrderRecords.Demand"/>), or why not.</summary>
public sealed record RecordTotal(string Reason, long Records, double Pieces);

/// <summary>What was imported, and whether it can be relied on.</summary>
/// <param name="DaysOld">Days from the newest data to today, 0 at least.</param>
/// <param name="NewerSource">When the source database on the server was written, where that was after the import read it; null where nothing newer waits.</param>
/// <param name="Doubts">What speaks against the order history being whole (<see cref="DemandAlerts"/>).</param>
public sealed record DataSummary(
    ImportRun? Import, ImportRun? Before, string? Interrupted, IReadOnlyList<TableCheck> Tables, IReadOnlyList<DataReach> Reach, int? DaysOld, IReadOnlyList<MonthTotal> Months,
    IReadOnlyList<StockTotal> Stock, IReadOnlyList<RecordTotal> Records, IReadOnlyList<DemandAlert> Doubts, DataLimits Limits, DateTime? NewerSource = null)
{
    /// <summary>The tables imported agree with their source, none lost much, the history is whole and nothing is old.</summary>
    public bool Sound => Interrupted == null && NewerSource == null && Import != null && Tables.Count > 0 && Tables.All(t => t.Agrees == true && !t.Lost) && Doubts.Count == 0 && !Reach.Any(r => r.Late) && DaysOld <= Limits.StaleDays;
}

/// <summary>An order record of DEMANDHISTORY_RAW, as far as it says whether it is demand.</summary>
public sealed record OrderRecord(
    string LORD, string LLINE, string ITEMNUM, string Warehouse, DateOnly LODTE, double LQORD, string? SBSWKT, long IS_CHANGED, DateOnly? CHANGE_DATE, string? HCUST);

/// <summary>What becomes of the order records, by the rules of <see cref="Sources.CustomerOrders"/>.</summary>
public static class OrderRecords
{
    public const string Demand = "Demand", Superseded = "Superseded", Assembly = "Assembly", Transfer = "Transfer", Excluded = "Excluded";

    /// <summary>Each record with what becomes of it: an earlier version of a line changed since, a kit received from assembly, another warehouse's order, or demand.</summary>
    public static IQueryable<JudgedRecord> Judged(IQueryable<OrderRecord> records, IQueryable<Customer> insiders) =>
        from l in records
        let line = new { l.LORD, l.LLINE }
        let latest = l.IS_CHANGED == l.IS_CHANGED.Max().Over(line) && (l.CHANGE_DATE == null || l.CHANGE_DATE == l.CHANGE_DATE.Max().Over(line))
        join c in insiders on l.HCUST equals c.CustomerCode into ours
        from c in ours.DefaultIfEmpty()
        select new JudgedRecord(
            l.Warehouse, l.LODTE.Year, l.LODTE.Month, l.LQORD, !latest ? Superseded : l.SBSWKT == "ASX" && l.LQORD < 0 ? Assembly : c != null ? Transfer : Demand);

    /// <summary>The records and pieces of each fate.</summary>
    public static IQueryable<RecordTotal> Totals(IQueryable<JudgedRecord> judged) =>
        from l in judged
        group l by l.Reason into g
        orderby g.Key
        select new RecordTotal(g.Key, g.Count(), g.Sum(l => l.LQORD));

    /// <summary>The lines placed each month at each warehouse, each line once.</summary>
    public static IQueryable<MonthCount> Months(IQueryable<JudgedRecord> judged) =>
        from l in judged
        where l.Reason != Superseded
        group l by new { l.Year, l.Month, l.Warehouse } into g
        select new MonthCount(g.Key.Year, g.Key.Month, g.Key.Warehouse, g.Count(), g.Sum(l => l.LQORD));
}

public sealed record JudgedRecord(string Warehouse, int Year, int Month, double LQORD, string Reason);

public sealed record MonthCount(int Year, int Month, string Warehouse, long Lines, double Pieces);

/// <summary>Whether the imported data can be relied on: held against the source, the import before, the calendar and the totals the business knows.</summary>
/// <param name="clock">What day it is; the system's without one.</param>
public sealed class DataSummaryDesk(PlanLake lake, RunDesk runs, RunSettings settings, TimeProvider? clock = null)
{
    /// <summary>The months shown, the one begun among them.</summary>
    public const int MonthsShown = 13;

    /// <summary>The tables that only grow.</summary>
    internal static readonly string[] Histories = ["DEMANDHISTORY_RAW", "PO_DELIVERY_HISTORY_RAW", "PO_FREIGHT_CHARGE", "CHANGELOG_IWI"];

    /// <summary>The tables planning reads, as planners know them, in the order they are shown; others imported come after.</summary>
    private static readonly (string Table, string Content)[] Contents =
    [
        ("DEMANDHISTORY_RAW", "Customer order lines"), ("STKOH_IWI_AVAIL", "Stock by item and warehouse"), ("STKOH", "Stock by bin"), ("PO_INTRANSIT_RAW", "Open purchase order lines"),
        ("PO_DELIVERY_HISTORY_RAW", "Received purchase order lines"), ("PO_FREIGHT_CHARGE", "Freight invoices"), ("IIM", "Item master"), ("IWI", "Item settings by warehouse"), ("VENDOR_MASTER", "Vendors and transport routes"),
        ("DPS", "Item replacements"), ("CUSTOMER_MASTER", "Customers"), ("SUPPLY_LANE", "Supply between warehouses"), ("ILM", "Bins"), ("IWM", "Warehouses"), ("MULTICURRENCY", "Exchange rates"), ("CHANGELOG_IWI", "Changes of item settings"), ("STOCK_LEDGER", "Stock movements"),
    ];

    private sealed record Received(string Warehouse, DateOnly ActualDeliveryDate, double? ReceivedQty);

    private sealed record Invoiced(DateOnly InvoiceDate);

    private sealed record Valued(string Warehouse, string ITEMNUM, double? QTYOH, double? ISCST);

    private readonly DataLimitStore _limits = new(settings.Overrides);

    /// <summary>The limits in force, and what was changed of them, the newest first.</summary>
    public (DataLimits Now, List<ChangeEntry> Changes) Limits() => (_limits.Now(), _limits.Changes());

    /// <summary>Sets from where the summary marks what it finds; why not, else null.</summary>
    public string? SetLimits(Person by, DataLimits limits)
    {
        if ((by.Lacks(Right.DataLimits) ?? limits.Wrong()) is string no) return no;
        _limits.Set(limits, by.Login);
        return null;
    }

    public DataSummary Open()
    {
        DataLimits limits = _limits.Now();
        ImportLog log = new(settings.Overrides);
        List<ImportRun> imports = log.Runs();
        ImportRun? import = imports.FirstOrDefault(), before = imports.Skip(1).FirstOrDefault();
        LakeWarehouse raw = new(lake);
        string? interrupted = runs.Last(LakeJobs.Import) is { Interrupted: true } ? "The last data import was interrupted and the data may be incomplete. Repeat the import." : null;
        // Kept to the millisecond: a second more is another file.
        DateTime? newer = import != null && runs.Source().Source is ImportSource there && there.Written > import.SourceWritten.AddSeconds(1) ? there.Written : null;
        List<TableCheck> tables = Tables(import == null ? [] : log.Tables(import.Id), before == null ? [] : log.Tables(before.Id), limits);
        if (!lake.Has("DEMANDHISTORY_RAW")) return new(import, before, interrupted, tables, [], null, [], [], [], [], limits) { NewerSource = newer };

        IReadOnlyList<InactiveItem> inactive = new InactiveItems(settings.Overrides).Now();
        using DataFrame orders = raw.Read("DEMANDHISTORY_RAW", "LORD", "LLINE", "ITEMNUM", "Warehouse", "LODTE", "LQORD", "SBSWKT", "IS_CHANGED", "CHANGE_DATE", "HCUST"), planned = InactiveItems.Without(orders, inactive);
        IQueryable<OrderRecord> records = orders.AsQueryable<OrderRecord>();
        IQueryable<Customer> insiders = new LakeStore(lake, raw, DateOnly.MaxValue).Internal.AsPolarsQueryable();

        // An excluded item's records are put aside first, as a run does not read them at all.
        List<RecordTotal> totals = OrderRecords.Totals(OrderRecords.Judged(planned.AsQueryable<OrderRecord>(), insiders)).ToList();
        long apart = orders.Height - planned.Height;
        if (apart > 0) totals.Add(new(OrderRecords.Excluded, apart, records.Sum(o => o.LQORD) - totals.Sum(t => t.Pieces)));

        using DataFrame? deliveries = Read(raw, "PO_DELIVERY_HISTORY_RAW", "Warehouse", "ActualDeliveryDate", "ReceivedQty"), open = Read(raw, "PO_INTRANSIT_RAW"), stock = Read(raw, "STKOH_IWI_AVAIL", "Warehouse", "ITEMNUM", "QTYOH", "ISCST"),
            freight = Read(raw, "PO_FREIGHT_CHARGE", "InvoiceDate");
        DateOnly? ordered = orders.IsEmpty ? null : records.Max(o => o.LODTE), received = deliveries == null ? null : deliveries.AsQueryable<Received>().Max(d => d.ActualDeliveryDate),
            bought = open == null ? null : open.AsQueryable<OpenLine>().Max(o => o.POEntryDate), invoiced = freight == null ? null : freight.AsQueryable<Invoiced>().Max(f => f.InvoiceDate);
        DateOnly? newest = new[] { ordered, received, bought }.Max();
        DataReach Reach(string content, string table, DateOnly? day, bool daily = true) => new(content, table, day, daily && day is DateOnly d && newest is DateOnly n ? n.DayNumber - d.DayNumber : null, limits.StaleDays);
        List<DataReach> reach =
        [
            Reach("Customer orders", "DEMANDHISTORY_RAW", ordered), Reach("Goods received", "PO_DELIVERY_HISTORY_RAW", received), Reach("Purchase orders entered", "PO_INTRANSIT_RAW", bought),
            Reach("Freight invoices", "PO_FREIGHT_CHARGE", invoiced, daily: false), // they come when the forwarder sends them
            Reach("Stock", "STKOH_IWI_AVAIL", null),
        ];
        return new(import, before, interrupted, tables, reach, newest is DateOnly last ? Math.Max(DateOnly.FromDateTime((clock ?? TimeProvider.System).GetLocalNow().DateTime).DayNumber - last.DayNumber, 0) : null,
            Months(OrderRecords.Judged(records, insiders), deliveries, ordered), Stock(stock, open), totals, Doubts(raw, ordered, inactive), limits, newer);
    }

    private DataFrame? Read(LakeWarehouse raw, string table, params string[] columns)
    {
        if (!lake.Has(table)) return null;
        DataFrame rows = raw.Read(table, columns);
        if (!rows.IsEmpty) return rows;
        rows.Dispose();
        return null;
    }

    private List<TableCheck> Tables(List<ImportedTable> now, List<ImportedTable> before, DataLimits limits)
    {
        Dictionary<string, ImportedTable> imported = now.ToDictionary(t => t.Table), earlier = before.ToDictionary(t => t.Table);
        IEnumerable<(string Table, string Content)> others = imported.Keys.Union(earlier.Keys).Except(Contents.Select(c => c.Table)).Where(t => PlanTables.Of(t) == null && !PlanTables.Logs.Contains(t)).Order(StringComparer.Ordinal).Select(t => (t, ""));
        return [.. Contents.Concat(others).Where(c => lake.Has(c.Table) || earlier.ContainsKey(c.Table)).Select(c => new TableCheck(
            c.Table, c.Content, imported.GetValueOrDefault(c.Table)?.SourceRows, imported.GetValueOrDefault(c.Table)?.Rows, lake.Has(c.Table) ? Iceberg.Detail(lake.Location(c.Table)).NumRecords ?? 0 : 0, earlier.GetValueOrDefault(c.Table)?.Rows,
            Histories.Contains(c.Table) ? limits.HistoryLoss : limits.OtherLoss))];
    }

    private static List<MonthTotal> Months(IQueryable<JudgedRecord> judged, DataFrame? deliveries, DateOnly? ordered)
    {
        if (ordered is not DateOnly last) return [];
        DateOnly from = new DateOnly(last.Year, last.Month, 1).AddMonths(1 - MonthsShown);
        Dictionary<(DateOnly Month, string Warehouse), MonthCount> placed = OrderRecords.Months(judged).ToList().ToDictionary(m => (new DateOnly(m.Year, m.Month, 1), m.Warehouse)), arrived = deliveries == null ? [] : (
            from d in deliveries.AsQueryable<Received>()
            group d by new { d.ActualDeliveryDate.Year, d.ActualDeliveryDate.Month, d.Warehouse } into g
            select new MonthCount(g.Key.Year, g.Key.Month, g.Key.Warehouse, g.Count(), g.Sum(d => d.ReceivedQty ?? 0))).ToList().ToDictionary(m => (new DateOnly(m.Year, m.Month, 1), m.Warehouse));
        return [.. placed.Keys.Union(arrived.Keys).Where(k => k.Month >= from).OrderByDescending(k => k.Month).ThenBy(k => k.Warehouse, StringComparer.Ordinal).Select(k => new MonthTotal(
            k.Month, k.Warehouse, placed.GetValueOrDefault(k)?.Lines ?? 0, placed.GetValueOrDefault(k)?.Pieces ?? 0, arrived.GetValueOrDefault(k)?.Lines ?? 0, arrived.GetValueOrDefault(k)?.Pieces ?? 0))];
    }

    private static List<StockTotal> Stock(DataFrame? stock, DataFrame? open)
    {
        var held = stock == null ? [] : (
            from s in stock.AsQueryable<Valued>()
            group s by s.Warehouse into g
            select new { g.Key, Items = (long)g.Count(s => s.QTYOH > 0), Pieces = g.Sum(s => s.QTYOH ?? 0), Value = g.Sum(s => (s.QTYOH ?? 0) * (s.ISCST ?? 0)) }).ToList().ToDictionary(s => s.Key);
        var coming = open == null ? [] : (
            from o in open.AsQueryable<OpenLine>()
            group o by o.Warehouse into g
            select new { g.Key, Lines = (long)g.Count(), Pieces = g.Sum(o => o.RemainingQty) }).ToList().ToDictionary(o => o.Key);
        return [.. held.Keys.Union(coming.Keys).Order(StringComparer.Ordinal).Select(w => new StockTotal(
            w, held.GetValueOrDefault(w)?.Items ?? 0, held.GetValueOrDefault(w)?.Pieces ?? 0, held.GetValueOrDefault(w)?.Value ?? 0, coming.GetValueOrDefault(w)?.Lines ?? 0, coming.GetValueOrDefault(w)?.Pieces ?? 0))];
    }

    /// <summary>The doubts a plan as of the last order would be held for (<see cref="PlanReleases"/>), whether one was run or not.</summary>
    private List<DemandAlert> Doubts(LakeWarehouse raw, DateOnly? ordered, IReadOnlyList<InactiveItem> inactive) =>
        ordered is not DateOnly day ? [] : [.. new PlanReleases(settings.Overrides).Of(new LakeStore(lake, raw, day) { Inactive = inactive }).Doubts];
}
