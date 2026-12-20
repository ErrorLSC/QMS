using System.Globalization;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Core.Decisions;

/// <summary>
/// An order a planner placed by hand on a day's plan, which has no such line: the route, how many, why, and the item's
/// figures as they were then.
/// </summary>
public sealed record ManualOrder(
    PlanLineKey Line, long Quantity, string? ITEMDESC, string? CXPPLC, long LeadDays, DateOnly ArrivalDate, long MOQ, long AvailableStock, long OnOrder, double SafetyStock,
    double Forecast, string DemandType, string ActivityLevel, string? LeadTimeSource, string ReasonCode, string? Note);

/// <summary>
/// The open PO lines of a route with nothing shipped yet: how many, what they weigh and take up together, packed, how many of
/// them are of unknown weight (and not in it), and when the oldest was ordered.
/// </summary>
public sealed record WaitingCargo(string VendorCode, string TransportMode, long Lines, double Kg, double Litres, long Unweighed, DateOnly Oldest);

/// <summary>
/// A way to buy an item for a warehouse: the days it takes, the forecast over them, or why it may not be taken
/// (<see cref="Routes.SwitchedOff"/>, <see cref="Routes.NeverFlies"/>, <see cref="Routes.NoLeadTime"/>); and what waits to go by it already.
/// </summary>
public sealed record ManualRoute(string VendorCode, string? VendorName, string TransportMode, long LeadDays, DateOnly ArrivalDate, double Forecast, string LeadTimeSource, string? Excluded,
    double? BaseCharge = null, double? CostPerKg = null, WaitingCargo? Waiting = null)
{
    /// <summary>What <paramref name="kg"/> gross add to a shipment that goes anyway, its base charge paid; null where no invoices tell.</summary>
    public double? Added(double kg) => CostPerKg is double each && kg > 0 ? Math.Max(each * kg, 0) : null;

    /// <summary>What a shipment of <paramref name="kg"/> gross costs by this route on its own, in yen, by the line its invoices fit; null where there are none.</summary>
    public double? Freight(double kg) => BaseCharge is double least && CostPerKg is double each && kg > 0 ? Math.Max(least + each * kg, 0) : null;
}

/// <summary>What a planner sees of an item before ordering it: its figures at the warehouse as planned, and the routes there are, the quickest first.</summary>
/// <param name="Cargo">What a piece weighs and takes up, packed: estimates, the weight from its product group where the master data have none.</param>
/// <param name="LengthM">How long a piece is, where its description says.</param>
/// <param name="MaxAirKg">The most the plan flies in one line; null: no limit.</param>
/// <param name="FromWarehouse">The warehouse that supplies this one: the item comes from there, not from a vendor.</param>
public sealed record ItemQuote(
    string ITEMNUM, string Warehouse, string? ITEMDESC, string? CXPPLC, double? Cost, long MOQ, long LotSize, long AvailableStock, long OnOrder, double SafetyStock, double FourWeeks,
    string DemandType, string ActivityLevel, IReadOnlyList<ManualRoute> Routes, string? FromWarehouse, ItemCargo Cargo, double? LengthM, double? MaxAirKg);

/// <summary>
/// The orders placed by hand, in the planners' file: append-only. Each stands among the lines of its day's plan
/// (<see cref="Worklist"/>, source <see cref="ProposedOrders.Manual"/>) and goes the way of the others from there: changed or
/// cancelled by a decision, approved by someone where it is large, sent to the buyers.
/// </summary>
public sealed class ManualOrders(string path)
{
    /// <summary>The twenty-sixth migration. Never edit it: add the next.</summary>
    public const string Schema = """
        CREATE TABLE manual_order (
            id INTEGER PRIMARY KEY,
            plan_date TEXT NOT NULL CHECK (plan_date GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            ITEMNUM TEXT NOT NULL CHECK (trim(ITEMNUM) <> ''),
            Warehouse TEXT NOT NULL CHECK (trim(Warehouse) <> ''),
            VendorCode TEXT NOT NULL CHECK (trim(VendorCode) <> ''),
            TransportMode TEXT NOT NULL CHECK (trim(TransportMode) <> ''),
            quantity INTEGER NOT NULL CHECK (quantity > 0),
            ITEMDESC TEXT,
            CXPPLC TEXT,
            lead_days INTEGER NOT NULL CHECK (lead_days >= 0),
            arrival_date TEXT NOT NULL CHECK (arrival_date GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            moq INTEGER NOT NULL,
            available INTEGER NOT NULL,
            on_order INTEGER NOT NULL,
            safety_stock REAL NOT NULL,
            forecast REAL NOT NULL,
            demand_type TEXT NOT NULL,
            activity_level TEXT NOT NULL,
            lead_source TEXT,
            reason_code TEXT NOT NULL REFERENCES reason_code (code),
            note TEXT,
            ordered_by TEXT NOT NULL CHECK (ordered_by <> ''),
            ordered_at TEXT NOT NULL,
            UNIQUE (plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode)
        ) STRICT;
        CREATE TRIGGER manual_order_no_update BEFORE UPDATE ON manual_order BEGIN SELECT RAISE(ABORT, 'manual_order is append-only: decide on its line'); END;
        CREATE TRIGGER manual_order_no_delete BEFORE DELETE ON manual_order BEGIN SELECT RAISE(ABORT, 'manual_order is append-only: decide on its line'); END;
        """;

    private readonly OverridesFile _file = new(path);

    /// <summary>The orders placed by hand on a day's plan, in the order placed.</summary>
    public List<ManualOrder> Of(DateOnly day)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = """
            SELECT ITEMNUM, Warehouse, VendorCode, TransportMode, quantity, ITEMDESC, CXPPLC, lead_days, arrival_date, moq, available, on_order, safety_stock, forecast,
                demand_type, activity_level, lead_source, reason_code, note
            FROM manual_order WHERE plan_date = $day ORDER BY id
            """;
        command.Parameters.AddWithValue("$day", Approval.Text(day));
        using SqliteDataReader r = command.ExecuteReader();
        string? Text(int i) => r.IsDBNull(i) ? null : r.GetString(i);
        List<ManualOrder> found = [];
        while (r.Read())
            found.Add(new(
                new(day, r.GetString(0), r.GetString(1), r.GetString(2), r.GetString(3)), r.GetInt64(4), Text(5), Text(6), r.GetInt64(7), Approval.Date(r.GetString(8)), r.GetInt64(9),
                r.GetInt64(10), r.GetInt64(11), r.GetDouble(12), r.GetDouble(13), r.GetString(14), r.GetString(15), Text(16), r.GetString(17), Text(18)));
        return found;
    }

    /// <summary>Writes an order and the decision that orders it, both or neither; the caller has checked them.</summary>
    internal LineDecision Insert(ManualOrder order, long snapshot, string by)
    {
        DateTime now = DateTime.UtcNow;
        string? note = string.IsNullOrWhiteSpace(order.Note) ? null : order.Note.Trim();
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        using (SqliteCommand command = connection.CreateCommand())
        {
            command.Transaction = transaction;
            command.CommandText = """
                INSERT INTO manual_order (plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode, quantity, ITEMDESC, CXPPLC, lead_days, arrival_date, moq, available, on_order,
                    safety_stock, forecast, demand_type, activity_level, lead_source, reason_code, note, ordered_by, ordered_at)
                VALUES ($day, $item, $warehouse, $vendor, $mode, $quantity, $description, $line, $lead, $arrival, $moq, $available, $onorder,
                    $safety, $forecast, $type, $activity, $source, $reason, $note, $by, $at)
                """;
            foreach (var (name, value) in new (string, object?)[]
            {
                ("$day", Approval.Text(order.Line.PlanDate)), ("$item", order.Line.ITEMNUM), ("$warehouse", order.Line.Warehouse), ("$vendor", order.Line.VendorCode),
                ("$mode", order.Line.TransportMode), ("$quantity", order.Quantity), ("$description", order.ITEMDESC), ("$line", order.CXPPLC), ("$lead", order.LeadDays),
                ("$arrival", Approval.Text(order.ArrivalDate)), ("$moq", order.MOQ), ("$available", order.AvailableStock), ("$onorder", order.OnOrder), ("$safety", order.SafetyStock),
                ("$forecast", order.Forecast), ("$type", order.DemandType), ("$activity", order.ActivityLevel), ("$source", order.LeadTimeSource), ("$reason", order.ReasonCode),
                ("$note", note), ("$by", by), ("$at", Approval.Text(now)),
            })
                command.Parameters.AddWithValue(name, value ?? DBNull.Value);
            command.ExecuteNonQuery();
        }
        LineDecision decision = DecisionStore.Insert(connection, transaction, new(order.Line, order.Quantity, order.ReasonCode, note), snapshot, order.Quantity, by, now);
        transaction.Commit();
        return decision;
    }

    /// <summary>An order as a line of its plan: what was ordered is what is recommended, so that approving it again orders the same.</summary>
    internal static ProposedOrder AsLine(ManualOrder o) => new(
        o.Line.ITEMNUM, o.Line.Warehouse, o.Line.VendorCode, o.Line.TransportMode, ProposedOrders.Manual, ProposedOrders.Manual, o.Quantity, o.LeadDays, o.ArrivalDate, null, "Y", null, null,
        o.DemandType, o.ActivityLevel, o.AvailableStock, o.OnOrder, o.SafetyStock, o.Forecast, 0, o.MOQ, o.ITEMDESC, o.CXPPLC, o.Line.PlanDate, o.LeadTimeSource, o.Quantity, 0,
        null, null, null, null, null, null, "ordered by hand, not proposed by the plan", null);

    /// <summary>What waits to be shipped to a warehouse by each vendor and mode: the open PO lines with nothing in transit.</summary>
    public static IQueryable<WaitingCargo> Waiting(IQueryable<Eta.OpenLine> lines, IQueryable<ItemCargo> goods, string warehouse) =>
        from l in lines
        where l.Warehouse == warehouse && l.InTransitQty == 0 && l.RemainingQty > 0
        join c in goods on l.ITEMNUM equals c.ITEMNUM into weighed
        from c in weighed.DefaultIfEmpty()
        let kg = c == null ? 0 : c.GrossKg * l.RemainingQty
        let litres = c == null ? 0 : c.Litres * l.RemainingQty
        group new { Kg = kg, Litres = litres, Unweighed = kg > 0 ? 0L : 1L, l.POEntryDate } by new { l.VendorCode, l.TransportMode } into g
        select new WaitingCargo(g.Key.VendorCode, g.Key.TransportMode, g.Count(), g.Sum(x => x.Kg), g.Sum(x => x.Litres), g.Sum(x => x.Unweighed), g.Min(x => x.POEntryDate));

    private sealed record Described(string ITEMNUM, string? IDESC, string? CXPPLC, double? ISCST);

    private sealed record Series(string ITEMNUM, string Warehouse, string ForecastSeriesJSON);

    private sealed record Vendor(string VendorCode, string? VendorName);

    /// <summary>
    /// What there is to know of an item before ordering it for a warehouse, on the plan of <paramref name="day"/> that
    /// <paramref name="store"/> reads; null where the item master has no such item.
    /// </summary>
    /// <param name="cargo">Which goods may never fly.</param>
    public static ItemQuote? Quote(ITableStore store, DateOnly day, string item, string warehouse, CargoRules cargo)
    {
        using Sources source = new(store);
        if (source.Table("IIM", "ITEMNUM", "IDESC", "CXPPLC", "ISCST").AsQueryable<Described>().Where(i => i.ITEMNUM == item).ToList().FirstOrDefault() is not Described master) return null;
        WarehouseOrdering? rules = source.Orderings().Where(o => o.ITEMNUM == item && o.Warehouse == warehouse).ToList().FirstOrDefault();
        Stock? stock = source.Stock().Where(s => s.ITEMNUM == item && s.Warehouse == warehouse).ToList().FirstOrDefault();
        DemandKind? kind = source.Table(DemandTypeTable.Name, "ITEMNUM", "Warehouse", "DemandType", "ActivityLevel").AsQueryable<DemandKind>().Where(k => k.ITEMNUM == item && k.Warehouse == warehouse).ToList().FirstOrDefault();
        ItemSafety? safety = source.Table(SafetyTable.Name).AsQueryable<ItemSafety>().Where(s => s.ITEMNUM == item && s.Warehouse == warehouse).ToList().FirstOrDefault();
        double[] weeks = source.Table(ForecastTable.Name, "ITEMNUM", "Warehouse", "ForecastSeriesJSON").AsQueryable<Series>().Where(f => f.ITEMNUM == item && f.Warehouse == warehouse)
            .ToList().FirstOrDefault() is Series series ? JsonSerializer.Deserialize<double[]>(series.ForecastSeriesJSON)! : [];
        // As MRP counts it: whole weeks, the last again beyond the horizon.
        double Over(long days) => weeks.Length == 0 ? 0 : Enumerable.Range(0, RouteSimulation.WeeksOf(days)).Sum(w => weeks[Math.Min(w, weeks.Length - 1)]);

        ItemCargo weighed = Cargo.Of(source.Goods(), cargo).Where(c => c.ITEMNUM == item).ToList()[0];
        Dictionary<(string, string), WaitingCargo> waiting = Waiting(source.OpenLines(), Cargo.Of(source.Goods(), cargo), warehouse).ToList().ToDictionary(w => (w.VendorCode, w.TransportMode));
        IQueryable<ItemPlace> place = new[] { new ItemPlace(item, warehouse) }.AsPolarsQueryable();
        List<RouteCandidate> candidates = Routes.Candidates(place, source.Routes(cargo) with { NeverFly = Cargo.NeverFly(source.Goods(), cargo) }).ToList();
        // What another warehouse sends is a transfer the plan makes, no order of a vendor's.
        Dictionary<string, string> lanes = source.Network.Where(l => l.ToWarehouse == warehouse).GroupBy(l => l.VendorCode).ToDictionary(g => g.Key, g => g.First().FromWarehouse);
        Dictionary<string, string?> names = source.Table("VENDOR_MASTER", "VendorCode", "VendorName").AsQueryable<Vendor>().ToList().DistinctBy(v => v.VendorCode).ToDictionary(v => v.VendorCode, v => v.VendorName?.Trim());
        return new(
            item, warehouse, master.IDESC?.Trim(), master.CXPPLC, master.ISCST, rules?.MOQ is > 0 and long moq ? moq : 1, rules?.WLOTS is > 0 and long lots ? lots : 1,
            (long)(stock?.AVAIL ?? 0), (long)(stock?.IONOD ?? 0), safety?.FinalSafetyStock ?? 0, weeks.Take(4).Sum(), kind?.DemandType ?? "", kind?.ActivityLevel ?? "",
            [
                .. candidates.Where(c => !lanes.ContainsKey(c.VendorCode)).OrderBy(c => c.Excluded != null).ThenBy(c => c.LeadDays).ThenBy(c => c.VendorCode, StringComparer.Ordinal)
                    .Select(c => new ManualRoute(
                        c.VendorCode, names.GetValueOrDefault(c.VendorCode), c.TransportMode, c.LeadDays, day.AddDays((int)c.LeadDays), Over(c.LeadDays),
                        $"prepare {c.PrepareSource}, {RouteLeadTimes.Describe("transport", c.TransportSource, c.TransportWhy)}", c.Excluded, c.BaseCharge, c.CostPerKg,
                        waiting.GetValueOrDefault((c.VendorCode, c.TransportMode)))),
            ],
            candidates.Select(c => lanes.GetValueOrDefault(c.VendorCode)).FirstOrDefault(w => w != null),
            weighed, Cargo.LengthOf(master.IDESC), cargo.MaxAirKg);
    }
}
