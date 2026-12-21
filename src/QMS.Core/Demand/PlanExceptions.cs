using Polars.CSharp.Linq;
using QMS.Core.LeadTime;
using QMS.Core.Route;

namespace QMS.Core.Demand;

/// <summary>
/// A symptom: what the plan cannot do, or not in time, for an item in a warehouse. <paramref name="ExceptionId"/> names it
/// the same on every run (item, warehouse, symptom), so that a plan planned again compares with the one before; its causes
/// are <see cref="ExceptionCause"/> rows.
/// </summary>
/// <param name="NeedDate">When the item is needed (the week its stock falls below the safety stock, else the as-of).</param>
/// <param name="ShortQty">What the plan cannot bring by then: the quantity it would order, or that comes late.</param>
public sealed record PlanException(string ExceptionId, string ITEMNUM, string Warehouse, DateOnly NeedDate, double ShortQty, string Symptom);

/// <summary>
/// A cause of a symptom (<paramref name="ExceptionId"/>), which may lie at another time and node than the symptom: what
/// (<paramref name="CauseCode"/>, the engine's), when (<paramref name="CauseDate"/>) and where (<paramref name="CauseItem"/>
/// at <paramref name="CauseLocation"/>, a warehouse or a vendor), and the object that holds it (<paramref name="ObjectKind"/>
/// and <paramref name="ObjectRef"/>, as <see cref="PlanExceptions"/> spells them). Where the cause is itself a symptom of
/// another node, <paramref name="ParentExceptionId"/> names it, and the causes make a chain. Empty texts, not nulls, in the key.
/// </summary>
public sealed record ExceptionCause(
    string ExceptionId, string CauseCode, DateOnly CauseDate, string CauseItem, string CauseLocation, string ObjectKind, string ObjectRef,
    string? ParentExceptionId, string? Detail);

/// <summary>
/// The plan's exceptions, symptom and cause apart (root-cause analysis): what cannot be bought or comes too late, and
/// why, down to the cell of master data, the route, the decision, the PO line, the resource or the constraint that holds
/// it. Planning engines write them in one shape: SmartMRP now, a finite supply model or a constrained solver later.
/// </summary>
public static class PlanExceptions
{
    public const string Name = "PLAN_EXCEPTIONS", Causes = "PLAN_EXCEPTION_CAUSES";

    public static readonly string[] Key = ["ExceptionId"];

    public static readonly string[] CauseKey = ["ExceptionId", "CauseCode", "ObjectKind", "ObjectRef"];

    /// <summary>The symptoms.</summary>
    public const string Unsourced = "Unsourced", Late = "Late";

    /// <summary>The symptom of forecast consumption: known orders ask more than the forecast of their window (<see cref="ForecastConsumption"/>).</summary>
    public const string OverConsumed = "OverConsumed";

    /// <summary>The symptom of pegging: a known order line met after it is wanted, or not at all (<see cref="Pegging"/>).</summary>
    public const string OrderLate = "OrderLate";

    /// <summary>The symptom of the network: what a warehouse is to be sent leaves its source late, or not at all (<see cref="Pegging"/>).</summary>
    public const string TransferLate = "TransferLate";

    /// <summary>The symptom of the return to forecast: forecast within the lead time met late or not at all (<see cref="ReturnToForecast"/>).</summary>
    public const string ForecastNotReturned = "ForecastNotReturned";

    /// <summary>The symptom of pegging: the safety stock is covered, by the end of the item's lead time, only in part (<see cref="Pegging"/>).</summary>
    public const string SafetyShort = "SafetyShort";

    /// <summary>The symptom of a data gap: known orders the stock's allocation does not hold (<see cref="ForecastConsumption"/>).</summary>
    public const string Unallocated = "Unallocated";

    /// <summary>The causes, the engine's codes (their labels are the planners' to word, in their file).</summary>
    public const string NoActiveSource = "NO_ACTIVE_SOURCE", RouteNotAllowed = "ROUTE_NOT_ALLOWED", NoRoute = "NO_ROUTE", NoLeadTime = "NO_LEAD_TIME",
        LateByLeadTime = "LATE_BY_LEADTIME", OrderAboveForecast = "ORDER_ABOVE_FORECAST",
        SupplyLate = "SUPPLY_LATE", NoSupply = "NO_SUPPLY", OrderNotAllocated = "ORDER_NOT_ALLOCATED",
        SafetyPoAfterLead = "SAFETY_PO_AFTER_LEAD", FlightNotApproved = "FLIGHT_NOT_APPROVED", Preempted = "PREEMPTED";

    /// <summary>Every cause the engine gives.</summary>
    public static readonly IReadOnlyList<string> AllCauses = [NoActiveSource, RouteNotAllowed, NoRoute, NoLeadTime, LateByLeadTime, OrderAboveForecast, SupplyLate, NoSupply, OrderNotAllocated, SafetyPoAfterLead, FlightNotApproved, Preempted];

    /// <summary>
    /// The kinds of object that hold a cause: a cell of master data (<c>VENDOR_MASTER[v, Vessel].IS_ACTIVE</c>), a route
    /// (<c>vendor|mode</c>), a planner's decision (its id), a PO line, a resource, a constraint, another exception, a transfer between warehouses (its reference at the source).
    /// </summary>
    public const string MasterCell = "master_cell", RouteObject = "route", Decision = "decision", PoLine = "po_line", Resource = "resource",
        Constraint = "constraint", Exception = "exception", OrderLineObject = "order_line",
        PlannedOrder = "planned_order", Transfer = "transfer";

    /// <summary>
    /// The symptoms and causes of SmartMRP's plan (<paramref name="orders"/>, its <see cref="SmartMrp.Unsourced"/> lines
    /// with them): an item that cannot be bought, a cause each of its routes not to be taken (<see cref="NoActiveSource"/>
    /// switched off, <see cref="RouteNotAllowed"/> not allowed for the goods), or <see cref="NoRoute"/> where it has none;
    /// and one whose order arrives after the week it is needed (<see cref="LateByLeadTime"/>, a cause a line late, by its route).
    /// <paramref name="orders"/> should be the plan made (a frame's rows): it is read in five branches, and a query in its
    /// place, wholly native, is planned and computed again in each.
    /// </summary>
    public static (IQueryable<PlanException> Symptoms, IQueryable<ExceptionCause> Causes) Of(IQueryable<SmartOrder> orders, MrpData data, DateOnly asOf)
    {
        var unsourced = orders.Where(o => o.Plan == SmartMrp.Unsourced);
        var late = orders.Where(o => o.Plan != SmartMrp.Unsourced && o.InTime == "N" && o.NeedDate != null);

        IQueryable<PlanException> symptoms =
            (from o in unsourced
             select new PlanException(o.ITEMNUM + "|" + o.Warehouse + "|" + Unsourced, o.ITEMNUM, o.Warehouse, o.NeedDate ?? asOf, (double)o.OrderQty, Unsourced))
            .Concat(
                from o in late
                group o by new { o.ITEMNUM, o.Warehouse } into g
                select new PlanException(g.Key.ITEMNUM + "|" + g.Key.Warehouse + "|" + Late, g.Key.ITEMNUM, g.Key.Warehouse, g.Min(o => o.NeedDate!.Value),
                    (double)g.Sum(o => o.OrderQty), Late));

        // An unsourced item's routes, each not to be taken and why; an item with none at all has no route.
        var places = unsourced.Select(o => new ItemPlace(o.ITEMNUM, o.Warehouse));
        var excluded = Routes.Candidates(places, SmartMrp.Masters(data)).Where(c => c.Excluded != null);
        var counted =
            from c in Routes.Candidates(places, SmartMrp.Masters(data))
            group c by new { c.ITEMNUM, c.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Routes = g.Count() };
        var routeless =
            from o in unsourced
            join n in counted on new { o.ITEMNUM, o.Warehouse } equals new { n.ITEMNUM, n.Warehouse } into had
            from n in had.DefaultIfEmpty()
            where n == null
            select o;
        IQueryable<ExceptionCause> causes =
            (from c in excluded
             let off = c.Excluded == Routes.SwitchedOff
             let barred = c.Excluded == Routes.NeverFlies
             let route = c.VendorCode + "|" + c.TransportMode
             // The cell of VENDOR_MASTER that switches the route off, spelled in the query: a helper method would run row by row.
             let cell = "VENDOR_MASTER[" + c.VendorCode + ", " + c.TransportMode + "].IS_ACTIVE"
             select new ExceptionCause(c.ITEMNUM + "|" + c.Warehouse + "|" + Unsourced, off ? NoActiveSource : barred ? RouteNotAllowed : NoLeadTime, asOf,
                 c.ITEMNUM, c.VendorCode,
                 off ? MasterCell : barred ? Constraint : RouteObject,
                 off ? cell : barred ? "air freight not permitted: " + route : route,
                 null,
                 off ? "inactive in the master data; maintain another vendor or route"
                     : barred ? "air freight not permitted; maintain a sea or land route"
                     : "no prepare time measured for the item, elsewhere, or for the vendor at the warehouse: maintain the route's lead time"))
            .Concat(
                from o in routeless
                select new ExceptionCause(o.ITEMNUM + "|" + o.Warehouse + "|" + Unsourced, NoRoute, asOf, o.ITEMNUM, o.Warehouse, RouteObject, "", null,
                    "no vendor and mode known for the item at the warehouse: maintain a route"))
            .Concat(
                from o in late
                select new ExceptionCause(o.ITEMNUM + "|" + o.Warehouse + "|" + Late, LateByLeadTime, asOf, o.ITEMNUM, o.VendorCode, RouteObject,
                    o.VendorCode + "|" + o.TransportMode, null, o.Plan + " line of " + o.OrderQty.ToString() + " takes " + o.LeadDays.ToString() + " days"));
        return (symptoms, causes);
    }
}
