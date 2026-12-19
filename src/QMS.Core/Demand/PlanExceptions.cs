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

    /// <summary>The causes, the engine's codes (their labels are the planners' to word, in their file).</summary>
    public const string NoActiveSource = "NO_ACTIVE_SOURCE", LateByLeadTime = "LATE_BY_LEADTIME";

    /// <summary>Every cause the engine gives.</summary>
    public static readonly IReadOnlyList<string> AllCauses = [NoActiveSource, LateByLeadTime];

    /// <summary>
    /// The kinds of object that hold a cause: a cell of master data (<c>VENDOR_MASTER[v, Vessel].IS_ACTIVE</c>), a route
    /// (<c>vendor|mode</c>), a planner's decision (its id), a PO line, a resource, a constraint, another exception.
    /// </summary>
    public const string MasterCell = "master_cell", RouteObject = "route", Decision = "decision", PoLine = "po_line", Resource = "resource",
        Constraint = "constraint", Exception = "exception";

    /// <summary>The cell of VENDOR_MASTER that switches a route off.</summary>
    private static string ActiveCell(string vendor, string mode) => "VENDOR_MASTER[" + vendor + ", " + mode + "].IS_ACTIVE";

    /// <summary>
    /// The symptoms and causes of SmartMRP's plan (<paramref name="orders"/>, its <see cref="SmartMrp.Unsourced"/> lines
    /// with them): an item that cannot be bought (<see cref="NoActiveSource"/>, a cause a route switched off, of its own
    /// or its main vendor's), and one whose order arrives after the week it is needed (<see cref="LateByLeadTime"/>, a
    /// cause a line late, by its route).
    /// </summary>
    public static (IQueryable<PlanException> Symptoms, IQueryable<ExceptionCause> Causes) Of(IQueryable<SmartOrder> orders, MrpData data, DateOnly asOf)
    {
        IQueryable<VendorMode> inactive = data.Routes.Inactive ?? Array.Empty<VendorMode>().AsPolarsQueryable();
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

        // An unsourced item's routes switched off, and its main vendor's.
        var places = unsourced.Select(o => new ItemPlace(o.ITEMNUM, o.Warehouse));
        var own =
            from c in Routes.Candidates(places, data.Routes)
            where !c.Active
            select new { c.ITEMNUM, c.Warehouse, c.VendorCode, c.TransportMode };
        var main =
            from o in unsourced
            join d in data.Descriptions on o.ITEMNUM equals d.ITEMNUM
            join x in inactive on d.IVEND equals x.VendorCode
            select new { o.ITEMNUM, o.Warehouse, x.VendorCode, x.TransportMode };
        IQueryable<ExceptionCause> causes =
            (from b in own.Union(main)
             select new ExceptionCause(b.ITEMNUM + "|" + b.Warehouse + "|" + Unsourced, NoActiveSource, asOf, b.ITEMNUM, b.VendorCode, MasterCell,
                 ActiveCell(b.VendorCode, b.TransportMode), null, "switched off in the master data: maintain another vendor or route"))
            .Concat(
                from o in late
                select new ExceptionCause(o.ITEMNUM + "|" + o.Warehouse + "|" + Late, LateByLeadTime, asOf, o.ITEMNUM, o.VendorCode, RouteObject,
                    o.VendorCode + "|" + o.TransportMode, null, o.Plan + " line of " + o.OrderQty.ToString() + " takes " + o.LeadDays.ToString() + " days"));
        return (symptoms, causes);
    }
}
