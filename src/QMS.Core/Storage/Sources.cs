using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Network;
using QMS.Core.Route;

namespace QMS.Core.Storage;

/// <summary>
/// The tables of a store as the chain reads them, each kept until this is disposed: the warehouse's raw tables by what
/// the steps take of them, and any table by name (<see cref="Table"/>).
/// </summary>
public sealed class Sources(ITableStore store) : IDisposable
{
    private sealed record DemandRow(
        string LORD, string LLINE, string ITEMNUM, string Warehouse, DateOnly LODTE, DateOnly? LRDTE, double LQORD, string? SBSWKT, long IS_CHANGED,
        DateOnly? CHANGE_DATE);

    private sealed record TypedRow(
        string LORD, string LLINE, string ITEMNUM, string Warehouse, DateOnly LODTE, DateOnly? LRDTE, double LQORD, string? SBSWKT, long IS_CHANGED,
        DateOnly? CHANGE_DATE, string? HCUST);

    private sealed record VendorRow(string VendorCode, string TransportMode, long TransportLeadTimeDays, string? IS_ACTIVE);

    private sealed record PlannedLine(string ITEMNUM, string Warehouse, long OrderQty, string Plan);

    private readonly List<DataFrame> _frames = [];

    /// <summary>A table's rows, every column or those named, kept until this is disposed.</summary>
    public DataFrame Table(string table, params string[] columns) => Keep(store.Read(table, columns));

    /// <summary>
    /// The customer order lines that are demand, each with the day ordered and the day wanted: the latest version of each
    /// line of DEMANDHISTORY_RAW, the real order table, but the kits received from assembly. A line changed in the ERP
    /// (IS_CHANGED, logged from 2025-04-29) is there once, as it is now; a line moved to another warehouse is there in
    /// both, the changed one the latest. DEMANDHISTORY, the table the chain read before, holds only the lines never
    /// changed: it missed every changed one (1,210 lines, 9,418 pieces).
    /// <para>
    /// A service job of work type ASX consumes its components (positive lines) and puts the finished kit into stock (a
    /// negative line); that receipt is not a return, and counted it took from the kit's sales. Other negative lines are
    /// returns (REP: bought by mistake and brought back) and do offset the demand. A line without a work type is demand.
    /// Python counted the receipts.
    /// </para>
    /// <para>
    /// The day wanted is LRDTE, but never before the order (74 lines ask for an earlier day, taken as wanted at once); a
    /// line without one is wanted when ordered.
    /// </para>
    /// </summary>
    public IQueryable<OrderLine> Orders() =>
        from l in Table("DEMANDHISTORY_RAW", "LORD", "LLINE", "ITEMNUM", "Warehouse", "LODTE", "LRDTE", "LQORD", "SBSWKT", "IS_CHANGED", "CHANGE_DATE")
            .AsQueryable<DemandRow>()
        let line = new { l.LORD, l.LLINE }
        where l.IS_CHANGED == l.IS_CHANGED.Max().Over(line) && (l.CHANGE_DATE == null || l.CHANGE_DATE == l.CHANGE_DATE.Max().Over(line))
        where l.SBSWKT != "ASX" || l.LQORD >= 0 // C#'s !=: a null work type is not ASX
        select new OrderLine(l.ITEMNUM, l.Warehouse, l.LODTE, l.LRDTE == null || l.LRDTE < l.LODTE ? l.LODTE : l.LRDTE.Value, l.LQORD, l.LORD, l.LLINE);

    /// <summary>The lanes goods are transferred by between the warehouses.</summary>
    public IReadOnlyList<SupplyLane> Network => store.Network;

    /// <summary>The order lines, each told whether it is an internal customer's, whose orders are no demand.</summary>
    private IQueryable<SentLine> Sent()
    {
        IQueryable<Customer> insiders = store.Internal.AsPolarsQueryable();
        return
            from l in Table("DEMANDHISTORY_RAW", "LORD", "LLINE", "ITEMNUM", "Warehouse", "LODTE", "LRDTE", "LQORD", "SBSWKT", "IS_CHANGED", "CHANGE_DATE", "HCUST").AsQueryable<TypedRow>()
            let line = new { l.LORD, l.LLINE }
            where l.IS_CHANGED == l.IS_CHANGED.Max().Over(line) && (l.CHANGE_DATE == null || l.CHANGE_DATE == l.CHANGE_DATE.Max().Over(line))
            where l.SBSWKT != "ASX" || l.LQORD >= 0
            join c in insiders on l.HCUST equals c.CustomerCode into ours
            from c in ours.DefaultIfEmpty()
            select new SentLine(l.ITEMNUM, l.Warehouse, l.LODTE, l.LRDTE == null || l.LRDTE < l.LODTE ? l.LODTE : l.LRDTE.Value, l.LQORD, l.LORD, l.LLINE, c != null, l.HCUST);
    }

    private sealed record SentLine(string ITEMNUM, string Warehouse, DateOnly Ordered, DateOnly Requested, double LQORD, string LORD, string LLINE, bool Transfer, string? HCUST);

    private sealed record NumberedRow(string LORD, string LLINE, DateOnly LODTE);

    /// <summary>The ERP's optional fields of the Demand Priority module: an order line's priority, a customer's type.</summary>
    public const string OrderPriorityColumn = "ORDER_PRIORITY", CustomerTypeColumn = "CustomerType";

    private sealed record PriorityRow(string LORD, string LLINE, string Warehouse, string? HCUST, long? ORDER_PRIORITY, long IS_CHANGED, DateOnly? CHANGE_DATE);

    private sealed record TypedCustomer(string CustomerCode, string? CustomerType);

    /// <summary>
    /// Each customer order line's priorities (<see cref="OrderPriority"/>): DEMANDHISTORY_RAW.ORDER_PRIORITY, the latest
    /// version of the line, and its customer's CUSTOMER_MASTER.CustomerType; none where the ERP sends neither column, and
    /// a line without either where it sends only one. Empty strings count as none.
    /// </summary>
    public IQueryable<OrderPriority> OrderPriorities()
    {
        bool ordered = store.ColumnsOf("DEMANDHISTORY_RAW").Contains(OrderPriorityColumn);
        bool typed = TryColumns(Customer.Table)?.Contains(CustomerTypeColumn) == true;
        if (!ordered && !typed) return Array.Empty<OrderPriority>().AsPolarsQueryable();
        IQueryable<PriorityRow> rows = ordered
            ? Table("DEMANDHISTORY_RAW", "LORD", "LLINE", "Warehouse", "HCUST", OrderPriorityColumn, "IS_CHANGED", "CHANGE_DATE").AsQueryable<PriorityRow>()
            : Table("DEMANDHISTORY_RAW", "LORD", "LLINE", "Warehouse", "HCUST", "IS_CHANGED", "CHANGE_DATE").AsQueryable<DemandKey>()
                .Select(r => new PriorityRow(r.LORD, r.LLINE, r.Warehouse, r.HCUST, null, r.IS_CHANGED, r.CHANGE_DATE));
        IQueryable<TypedCustomer> customers = typed
            ? Table(Customer.Table, "CustomerCode", CustomerTypeColumn).AsQueryable<TypedCustomer>().Where(c => c.CustomerType != null && c.CustomerType != "")
            : Array.Empty<TypedCustomer>().AsPolarsQueryable();
        return
            from l in rows
            let line = new { l.LORD, l.LLINE, l.Warehouse }
            where l.IS_CHANGED == l.IS_CHANGED.Max().Over(line) && (l.CHANGE_DATE == null || l.CHANGE_DATE == l.CHANGE_DATE.Max().Over(line))
            join c in customers on l.HCUST equals c.CustomerCode into kind
            from c in kind.DefaultIfEmpty()
            where l.ORDER_PRIORITY != null || c != null
            select new OrderPriority(l.Warehouse, l.LORD + "|" + l.LLINE, l.ORDER_PRIORITY, c == null ? null : c.CustomerType);
    }

    private sealed record DemandKey(string LORD, string LLINE, string Warehouse, string? HCUST, long IS_CHANGED, DateOnly? CHANGE_DATE);

    /// <summary>A table's columns; null where the store has no such table.</summary>
    private IReadOnlyList<string>? TryColumns(string table)
    {
        try { return store.ColumnsOf(table); }
        catch (InvalidOperationException) { return null; }
    }

    /// <summary>Every order line there is, demand or not, once however often it was changed: to see which numbers an order lacks.</summary>
    public IQueryable<NumberedLine> Numbered() =>
        Table("DEMANDHISTORY_RAW", "LORD", "LLINE", "LODTE").AsQueryable<NumberedRow>().GroupBy(l => new { l.LORD, l.LLINE }).Select(g => new NumberedLine(g.Key.LORD, g.Key.LLINE, g.Min(l => l.LODTE)));

    /// <summary>The customers' order lines (<see cref="CustomerOrders"/>) with who ordered each.</summary>
    public IQueryable<AskedLine> Asked() => Sent().Where(l => !l.Transfer).Select(l => new AskedLine(l.ITEMNUM, l.Warehouse, l.Ordered, l.Requested, l.LQORD, l.LORD, l.HCUST));

    /// <summary>The order lines (<see cref="Orders"/>) that are demand: not the internal customers' (<see cref="Customer"/>), whose need is planned, not forecast.</summary>
    public IQueryable<OrderLine> CustomerOrders() =>
        store.Internal.Count == 0 ? Orders() : Sent().Where(l => !l.Transfer).Select(l => new OrderLine(l.ITEMNUM, l.Warehouse, l.Ordered, l.Requested, l.LQORD, l.LORD, l.LLINE));

    /// <summary>
    /// The demand a warehouse's safety stock covers: its customers' and those of the warehouses it supplies, each on its
    /// day. Not the transfer orders: they come in lumps. The same as <see cref="Lines()"/> without a network.
    /// </summary>
    public IQueryable<DemandLine> EchelonLines()
    {
        if (Network.Count == 0) return Lines();
        IQueryable<DemandLine> lines = Keep(Lines().ToDataFrame()).AsQueryable<DemandLine>(), all = lines;
        // Only of the items the other keeps: a warehouse may have its parts from one and its long goods from another.
        foreach (var (source, to) in SupplyLanes.Supplied(Network))
            all = all.Concat(
                from l in lines
                where l.Warehouse == to
                join w in WarehouseItems().Where(w => w.Warehouse == source) on l.ITEMNUM equals w.ITEMNUM
                select new DemandLine(l.ITEMNUM, source, l.Date, l.LQORD));
        return all;
    }

    /// <summary>The transfers the plan in hand has (PLANNED_TRANSFERS, of the MRP run before); none without a network.</summary>
    public IReadOnlyList<PlannedTransfer> PlannedTransfers() => Network.Count == 0 ? [] : Table(Transfers.Name).AsQueryable<PlannedTransfer>().ToList();

    /// <summary>The order lines as demand (<see cref="Orders"/>), each on the day the store's <see cref="ITableStore.DemandDate"/> counts it.</summary>
    public IQueryable<DemandLine> Lines() => Lines(store.DemandDate);

    /// <summary>
    /// The order lines as demand (<see cref="Orders"/>), each on the day ordered or the day wanted. By the day wanted, a line
    /// wanted later than ordered leaves a line of 0 on the day ordered as well: the item was asked for from then, and one
    /// whose orders are all wanted after the as-of is classified (a New Item) and planned, its orders waiting in its stock.
    /// </summary>
    /// <remarks>
    /// An internal customer's order (<see cref="Customer"/>) leaves a line of 0: no customer asked, but the
    /// item is sent from here, and is to be planned here even where only the others sell it.
    /// </remarks>
    public IQueryable<DemandLine> Lines(DemandDate basis) =>
        store.Internal.Count > 0
            ? Sent().Select(o => new DemandLine(o.ITEMNUM, o.Warehouse, basis == DemandDate.Requested && !o.Transfer ? o.Requested : o.Ordered, o.Transfer ? 0 : o.LQORD))
                .Concat(Sent().Where(o => basis == DemandDate.Requested && !o.Transfer && o.Requested > o.Ordered).Select(o => new DemandLine(o.ITEMNUM, o.Warehouse, o.Ordered, 0)))
            : basis == DemandDate.Requested
            ? Orders().Select(o => new DemandLine(o.ITEMNUM, o.Warehouse, o.Requested, o.LQORD))
                .Concat(Orders().Where(o => o.Requested > o.Ordered).Select(o => new DemandLine(o.ITEMNUM, o.Warehouse, o.Ordered, 0)))
            : Orders().Select(o => new DemandLine(o.ITEMNUM, o.Warehouse, o.Ordered, o.LQORD));

    /// <summary>The items replaced by others (DPS).</summary>
    public IQueryable<Replacement> Replacements() =>
        Table("DPS", "ITEMNUM_PARENT", "ITEMNUM_CHILD", "TYPE", "USING_EXISTING").AsQueryable<Replacement>();

    /// <summary>The vendors' lead time by mode (VENDOR_MASTER), of the active vendors only or of all.</summary>
    public IQueryable<VendorLeadTime> Vendors(bool activeOnly) =>
        from v in Table("VENDOR_MASTER", "VendorCode", "TransportMode", "TransportLeadTimeDays", "IS_ACTIVE").AsQueryable<VendorRow>()
        where !activeOnly || v.IS_ACTIVE == "Y"
        select new VendorLeadTime(v.VendorCode, v.TransportMode, v.TransportLeadTimeDays);

    /// <summary>The routes the master data have switched off: VENDOR_MASTER's rows of a vendor and mode not active (IS_ACTIVE other than Y).</summary>
    public IQueryable<VendorMode> Inactive() =>
        from v in Table("VENDOR_MASTER", "VendorCode", "TransportMode", "TransportLeadTimeDays", "IS_ACTIVE").AsQueryable<VendorRow>()
        where v.IS_ACTIVE != "Y" // C#'s !=: a null is not active, as Vendors(activeOnly) reads it
        select new VendorMode(v.VendorCode, v.TransportMode);

    /// <summary>
    /// The transport days that come before the measured ones (the store's <see cref="ITableStore.Overrides"/>, a
    /// scenario's): none in production.
    /// </summary>
    public IQueryable<TransportOverride> TransportOverrides() =>
        Keep(DataFrame.From<TransportOverride>([.. store.Overrides
            .Where(o => o.Table == "VENDOR_MASTER" && o.Column == "TransportLeadTimeDays")
            .Select(o => new TransportOverride(
                o.VendorCode!, o.TransportMode!, long.Parse(o.Value.Trim(), System.Globalization.CultureInfo.InvariantCulture), o.Note ?? "override"))]))
        .AsQueryable<TransportOverride>();

    /// <summary>
    /// The transit days the store's freight tariffs give each vendor's lane by a mode to each warehouse (a lane of its own,
    /// else through the port the warehouses share): none where no transit days are entered.
    /// </summary>
    public IQueryable<LaneTransit> LaneTransits()
    {
        Freight.FreightBook book = store.Tariffs;
        if (book.Transits.Count == 0) return Array.Empty<LaneTransit>().AsPolarsQueryable();
        string[] warehouses = [.. WarehouseItems().Select(w => w.Warehouse).Distinct().ToList().Order(StringComparer.Ordinal)];
        List<LaneTransit> found = [];
        foreach (var v in Vendors(activeOnly: false).Select(v => new { v.VendorCode, v.TransportMode }).Distinct().ToList())
            foreach (string w in warehouses)
                if (book.TransitDays(v.TransportMode, new(Freight.FreightNode.Vendor, v.VendorCode), new(Freight.FreightNode.Warehouse, w)) is var (days, how))
                    found.Add(new(v.VendorCode, v.TransportMode, w, days, how));
        return Keep(DataFrame.From<LaneTransit>(found)).AsQueryable<LaneTransit>();
    }

    /// <summary>The prepare days of vendors, or of one of their items, that come before the measured ones, as <see cref="TransportOverrides"/>.</summary>
    public IQueryable<PrepareOverride> PrepareOverrides() =>
        Keep(DataFrame.From<PrepareOverride>([.. store.Overrides
            .Where(o => o.Table == QMS.Core.Scenarios.Overlays.VendorPrepare)
            .Select(o => new PrepareOverride(o.VendorCode!, long.Parse(o.Value.Trim(), System.Globalization.CultureInfo.InvariantCulture), o.Note ?? "override", o.ITEMNUM))]))
        .AsQueryable<PrepareOverride>();

    /// <summary>The planners' forecasts of the store (<see cref="ITableStore.ForecastAdjustments"/>).</summary>
    public IReadOnlyList<ForecastAdjustment> ForecastAdjustments => store.ForecastAdjustments;

    /// <summary>The route priorities of the store (<see cref="ITableStore.Priorities"/>).</summary>
    public IQueryable<RoutePriority> Priorities() => Keep(DataFrame.From<RoutePriority>([.. store.Priorities])).AsQueryable<RoutePriority>();

    /// <summary>Each vendor's code under its group's global code, once (VENDOR_MASTER).</summary>
    public IQueryable<VendorGlobalCode> VendorCodes() => Table("VENDOR_MASTER", "VendorCode", "GlobalCode").AsQueryable<VendorGlobalCode>().Distinct();

    /// <summary>The freight invoices (PO_FREIGHT_CHARGE); with <paramref name="port"/>, those of a warehouse, every warehouse taken as the one port.</summary>
    public IQueryable<FreightInvoice> Invoices(bool port = false)
    {
        IQueryable<FreightInvoice> all = Table("PO_FREIGHT_CHARGE").AsQueryable<FreightInvoice>();
        return !port ? all :
            from f in all
            where f.Warehouse != null
            select new FreightInvoice(
                f.InvoiceDate, f.TransportMode, f.ShipmentNum, f.SupplierGlobalCode, f.InvoiceTotal, f.POCurrency, f.ItemTotal, FclSimulation.Port, f.GrossWeight,
                f.FreightCharge);
    }

    /// <summary>The exchange rates (MULTICURRENCY).</summary>
    public IQueryable<CurrencyRate> Rates() => Table("MULTICURRENCY").AsQueryable<CurrencyRate>();

    /// <summary>What SmartMRP flies of each item (its Bridge lines in SMART_MRP_ORDERS), summed.</summary>
    public IQueryable<Bridged> Bridges() =>
        from o in Table(MrpTable.Name, "ITEMNUM", "Warehouse", "OrderQty", "Plan").AsQueryable<PlannedLine>()
        where o.Plan == SmartMrp.Bridge
        group o.OrderQty by new { o.ITEMNUM, o.Warehouse } into g
        select new Bridged(g.Key.ITEMNUM, g.Key.Warehouse, g.Sum());

    public IQueryable<ItemMaster> ItemMasters() => Table("IIM", "ITEMNUM", "RPFLAG").AsQueryable<ItemMaster>();

    /// <summary>What the plan before committed to each week (<see cref="ITableStore.Previous"/> of RETURN_TO_FORECAST); none at the first.</summary>
    public IQueryable<Commitment> Commitments()
    {
        using DataFrame? before = store.Previous(ReturnToForecast.Name);
        return Keep(before?.Select("ITEMNUM", "Warehouse", "WeekStart", "Rtf") ?? DataFrame.From<Commitment>([])).AsQueryable<Commitment>();
    }

    public IQueryable<ItemCost> Costs() => Table("IIM", "ITEMNUM", "ISCST").AsQueryable<ItemCost>();

    public IQueryable<ItemDescription> Descriptions() => Table("IIM", "ITEMNUM", "IDESC", "IVEND", "VNDNAM", "CXPPLC").AsQueryable<ItemDescription>();

    /// <summary>Each item's main vendor and gross weight by <paramref name="cargo"/>'s packing, computed once: the routes read it in many branches.</summary>
    public IQueryable<ItemWeight> Weights(CargoRules cargo) =>
        Keep(Cargo.Weights(Table("IIM", "ITEMNUM", "IVEND").AsQueryable<ItemVendor>(), Cargo.Of(Goods(), cargo)).ToDataFrame()).AsQueryable<ItemWeight>();

    public IQueryable<ItemGoods> Goods() => Table("IIM", "ITEMNUM", "CXPPLC", "PGC", "IDESC", "NETWEIGHT_KG", "ISCST").AsQueryable<ItemGoods>();

    public IQueryable<WarehouseItem> WarehouseItems() =>
        from w in Table("IWI", "ITEMNUM", "Warehouse", "WLEAD", "WSAFE").AsQueryable<WarehouseItem>()
        join f in FloorCells() on new { w.ITEMNUM, w.Warehouse } equals new { f.ITEMNUM, f.Warehouse } into floored
        from f in floored.DefaultIfEmpty()
        select new WarehouseItem(w.ITEMNUM, w.Warehouse, w.WLEAD, f == null ? w.WSAFE : f.Floor);

    /// <summary>A planner's safety stock floor of an item at a warehouse, valid as of the run; 0 where the last one has ended.</summary>
    private sealed record FloorCell(string ITEMNUM, string Warehouse, long Floor);

    /// <summary>
    /// The planners' safety stock floors (<see cref="QMS.Core.Scenarios.Overlays.IsFloor"/>, the store's overrides):
    /// where one is kept, IWI's WSAFE is the ERP's copy of it, or what is left there after it ended, and gives way to it.
    /// </summary>
    private IQueryable<FloorCell> FloorCells() =>
        Keep(DataFrame.From<FloorCell>([.. store.Overrides
            .Where(QMS.Core.Scenarios.Overlays.IsFloor)
            .GroupBy(o => (o.ITEMNUM!, o.Warehouse!)).Select(g => g.First())
            .Select(o => new FloorCell(o.ITEMNUM!, o.Warehouse!, (long)Math.Ceiling(double.Parse(o.Value.Trim(), System.Globalization.CultureInfo.InvariantCulture))))]))
        .AsQueryable<FloorCell>();

    /// <summary>
    /// The planners' target service levels by item (<see cref="QMS.Core.Scenarios.Overlays.IsService"/>, the store's
    /// overrides, the newest of a cell first), as shares: they come before the matrix and the score.
    /// </summary>
    public IQueryable<ServiceOverride> ServiceOverrides() =>
        Keep(DataFrame.From<ServiceOverride>([.. store.Overrides
            .Where(QMS.Core.Scenarios.Overlays.IsService)
            .GroupBy(o => (o.ITEMNUM!, o.Warehouse!)).Select(g => g.First())
            .Select(o => new ServiceOverride(o.ITEMNUM!, o.Warehouse!, int.Parse(o.Value.Trim(), System.Globalization.CultureInfo.InvariantCulture) / 100.0))]))
        .AsQueryable<ServiceOverride>();

    /// <summary>
    /// Each item's safety stock floor and where it comes from: a planner's (<see cref="SafetyFloor.Planner"/>, with a
    /// reason and an end), or the ERP's WSAFE that no planner has taken over (<see cref="SafetyFloor.Erp"/>, to review);
    /// none (an empty source) where there is no floor.
    /// </summary>
    public IQueryable<SafetyFloor> Floors() =>
        from w in Table("IWI", "ITEMNUM", "Warehouse", "WLEAD", "WSAFE").AsQueryable<WarehouseItem>()
        join f in FloorCells() on new { w.ITEMNUM, w.Warehouse } equals new { f.ITEMNUM, f.Warehouse } into floored
        from f in floored.DefaultIfEmpty()
        let floor = f == null ? w.WSAFE ?? 0 : f.Floor
        select new SafetyFloor(w.ITEMNUM, w.Warehouse, floor, floor <= 0 ? "" : f == null ? SafetyFloor.Erp : SafetyFloor.Planner);

    public IQueryable<WarehouseOrdering> Orderings() =>
        from o in Table("IWI", "ITEMNUM", "Warehouse", "WLEAD", "WSAFE", "MOQ", "WLOTS").AsQueryable<WarehouseOrdering>()
        join f in FloorCells() on new { o.ITEMNUM, o.Warehouse } equals new { f.ITEMNUM, f.Warehouse } into floored
        from f in floored.DefaultIfEmpty()
        select new WarehouseOrdering(o.ITEMNUM, o.Warehouse, o.WLEAD, f == null ? o.WSAFE : f.Floor, o.MOQ, o.WLOTS);

    public IQueryable<Stock> Stock() => Table("STKOH_IWI_AVAIL", "ITEMNUM", "Warehouse", "AVAIL", "IONOD").AsQueryable<Stock>();

    /// <summary>What is on hand of each item and what of it is available, not allocated (STKOH_IWI_AVAIL).</summary>
    public IQueryable<OnHand> OnHand() => Table("STKOH_IWI_AVAIL", "ITEMNUM", "Warehouse", "QTYOH", "AVAIL").AsQueryable<OnHand>();

    public IQueryable<Delivery> Deliveries() => Table("PO_DELIVERY_HISTORY_RAW").AsQueryable<Delivery>();

    public IQueryable<OpenLine> OpenLines() => Table("PO_INTRANSIT_RAW").AsQueryable<OpenLine>();

    /// <summary>
    /// The routes' master data: preferences, weights, transport and prepare stats, the active vendors' lead times, the
    /// warehouse items, the routes switched off, and the transport days that come before the measured. Every step ranks an
    /// item's routes by the same weight: the gross, by <paramref name="cargo"/>.
    /// </summary>
    public RouteMasters Routes(CargoRules cargo) =>
        new(
            Table(LeadTimeTables.Preferences).AsQueryable<TransportPreference>(), Weights(cargo), Table(LeadTimeTables.Transport).AsQueryable<TransportStats>(),
            Vendors(activeOnly: true), Table(LeadTimeTables.Prepare).AsQueryable<PrepareStats>(), WarehouseItems(), Inactive(), TransportOverrides(), Priorities: Priorities(),
            Network: Network.Count == 0 ? null : Network.AsPolarsQueryable(), PrepareOverrides: PrepareOverrides(), Lanes: LaneTransits());

    /// <summary>
    /// The changes of items' lead times (CHANGELOG_IWI, field WLEAD), each with what it was before: text such as 24.0 in
    /// the log, read as whole days; empty where it was not set.
    /// </summary>
    public IQueryable<LeadTimeChange> LeadTimeChanges()
    {
        DataFrame log = Table("CHANGELOG_IWI", "ITEMNUM", "Warehouse", "FIELD_NAME", "CHANGE_DATE", "OLD_VALUE");
        return Keep(log.Filter(Polars.CSharp.Polars.Col("FIELD_NAME") == Polars.CSharp.Polars.Lit("WLEAD")).Select(
                Polars.CSharp.Polars.Col("ITEMNUM"), Polars.CSharp.Polars.Col("Warehouse"), Polars.CSharp.Polars.Col("CHANGE_DATE"),
                Polars.CSharp.Polars.Col("OLD_VALUE").Cast(DataType.Float64, strict: false).Cast(DataType.Int64).Alias("WLEAD")))
            .AsQueryable<LeadTimeChange>();
    }

    private DataFrame Keep(DataFrame frame)
    {
        _frames.Add(frame);
        return frame;
    }

    public void Dispose()
    {
        foreach (DataFrame frame in _frames) frame.Dispose();
        _frames.Clear();
    }
}
