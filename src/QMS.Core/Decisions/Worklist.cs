using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Storage;
using static Polars.CSharp.Polars;

namespace QMS.Core.Decisions;

/// <summary>Why a decision was not recorded.</summary>
public enum DecisionRefusal
{
    /// <summary>The day has no published plan.</summary>
    NotPublished,
    /// <summary>The plan was published again since the planner saw it.</summary>
    Republished,
    /// <summary>The published plan has no such line.</summary>
    NoSuchLine,
    /// <summary>The decision breaks a rule (<see cref="DecisionStore.Check"/>).</summary>
    Invalid,
}

/// <summary>Several decisions recorded together, or why none was: the first refused.</summary>
public sealed record DecisionsOutcome(IReadOnlyList<LineDecision> Decisions, DecisionRefusal? Refusal = null, string? Message = null);

/// <summary>A decision recorded, or why not.</summary>
public sealed record DecisionOutcome(LineDecision? Decision, DecisionRefusal? Refusal, string? Message);

/// <summary>
/// The lines planners decide on: a day's published PROPOSED_ORDERS (<see cref="ProposedOrders"/>: SmartMRP's, and the
/// consolidation's in place of those by sea it replaces) and the orders placed by hand on it (<see cref="ManualOrders"/>), with each line's current decision. Only what is published is
/// decided on, never a draft. A day published before there was such a table has SmartMRP's lines.
/// </summary>
/// <remarks>
/// A day's plan version is the snapshot its tag (<see cref="PlanLake.Tag"/>) points at: a day is tagged each time it is
/// published, and publishing another day leaves it be, so decisions on one day do not go stale when the next is planned.
/// A decision is stale when the day was published again after it was made: the planner decided on another plan.
/// </remarks>
public sealed class Worklist(PlanLake lake, DecisionStore decisions)
{
    public const string Stale = "Stale";

    private readonly ManualOrders _manual = new(decisions.Path);

    /// <summary>The columns of a plan line a decision needs.</summary>
    public sealed record PlanLine(string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, long OrderQty);

    private sealed record ReplacedLine(string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, string? ReplacedBy);

    /// <summary>The quantity <paramref name="plan"/> recommends for the line <paramref name="key"/>: none where it has no such line.</summary>
    public static IQueryable<long> Recommended(IQueryable<PlanLine> plan, PlanLineKey key) =>
        plan.Where(l => l.ITEMNUM == key.ITEMNUM && l.Warehouse == key.Warehouse && l.VendorCode == key.VendorCode && l.TransportMode == key.TransportMode)
            .Select(l => l.OrderQty);

    /// <summary>The reasons decisions gave, the retired too.</summary>
    internal List<Reason> Reasons() => decisions.Reasons(retired: true);

    /// <summary>The version of <paramref name="day"/>'s published plan; null where it has none.</summary>
    public long? Version(DateOnly day) => lake.SnapshotOf(Table(day), PlanLake.Tag(day));

    private string Table(DateOnly day) => lake.SnapshotOf(ProposedOrders.Name, PlanLake.Tag(day)) != null ? ProposedOrders.Name : MrpTable.Name;

    /// <summary>The day's published lines, or with <paramref name="replaced"/> those the consolidation replaced, with every column of <see cref="ProposedOrder"/>.</summary>
    private DataFrame Lines(DateOnly day, bool replaced = false)
    {
        using DataFrame plan = lake.ReadDay(Table(day), day, PlanLake.Tag(day));
        using DataFrame whole = Whole(plan, ProposedOrders.Mrp);
        Expr live = Col(nameof(ProposedOrder.ReplacedBy)).IsNull();
        if (replaced) return whole.Filter(!live);
        DataFrame lines = whole.Filter(live);
        // What the plan itself has come to propose since takes the place of the order placed by hand.
        HashSet<PlanLineKey> planned = [];
        List<ManualOrder> manual = _manual.Of(day);
        if (manual.Count > 0) planned = [.. lines.AsQueryable<PlanLine>().ToList().Select(l => new PlanLineKey(day, l.ITEMNUM, l.Warehouse, l.VendorCode, l.TransportMode))];
        manual.RemoveAll(o => planned.Contains(o.Line));
        if (manual.Count == 0) return lines;
        using (lines)
        using (PolarsSchema schema = lines.Schema)
        using (DataFrame rows = DataFrame.From<ProposedOrder>(manual.Select(ManualOrders.AsLine)))
        using (DataFrame alike = rows.Select([.. lines.Columns.Select(c => (IntoExprColumn)(rows.Columns.Contains(c) ? Col(c) : LitNull()).Cast(schema[c]).Alias(c))]))
            return DataFrame.Concat([lines, alike]);
    }

    /// <summary>
    /// Places an order by hand on the plan version <paramref name="seen"/> (null: whatever is published now): it stands among
    /// the day's lines, decided at its quantity. Where there is such a line already, that one is to be decided on.
    /// </summary>
    public DecisionOutcome Order(ManualOrder order, long? seen, string by)
    {
        PlanLineKey key = order.Line;
        if (Version(key.PlanDate) is not long version) return new(null, DecisionRefusal.NotPublished, $"No published plan exists for {key.PlanDate:yyyy-MM-dd}.");
        if (seen is long s && s != version) return new(null, DecisionRefusal.Republished, $"The plan of {key.PlanDate:yyyy-MM-dd} has been republished. Reload it and try again.");
        if (order.Quantity < 1) return new(null, DecisionRefusal.Invalid, "The order quantity must be at least 1.");
        if (string.IsNullOrEmpty(order.ReasonCode)) return new(null, DecisionRefusal.Invalid, "A reason is required for manual orders.");
        using (DataFrame lines = Lines(key.PlanDate))
            if (Recommended(lines.AsQueryable<PlanLine>(), key).ToList() is [long there, ..])
                return new(null, DecisionRefusal.Invalid, $"{key.ITEMNUM} from {key.VendorCode} by {key.TransportMode} already exists with {there} pieces. Change that line instead.");
        if (decisions.Check(new(key, order.Quantity, order.ReasonCode, order.Note), order.Quantity) is string broken) return new(null, DecisionRefusal.Invalid, broken);
        return new(_manual.Insert(order, version, by), null, null);
    }

    /// <summary><paramref name="plan"/> with every column of <see cref="ProposedOrder"/>: those it lacks empty, its source <paramref name="source"/> where it says none.</summary>
    private static DataFrame Whole(DataFrame plan, string source)
    {
        using DataFrame shape = DataFrame.From<ProposedOrder>([]);
        using PolarsSchema schema = shape.Schema;
        return plan.WithColumns(
        [
            .. shape.Columns.Except(plan.Columns).Select(c => (IntoExprColumn)(c == nameof(ProposedOrder.Source) ? Lit(source) : LitNull().Cast(schema[c])).Alias(c)),
        ]);
    }

    /// <summary>The day's published flights that only an approval can order (<see cref="Fcl.Flights"/>); null where the day has none kept.</summary>
    public DataFrame? Flights(DateOnly day) =>
        lake.Published(Fcl.Flights.Name, day);

    /// <summary>Which supply of the day's published plan meets which demand (<see cref="Pegging"/>); null where the day has none kept.</summary>
    public DataFrame? Pegs(DateOnly day) => lake.Published(Pegging.Name, day);

    /// <summary>The newest day published; null where none is.</summary>
    public DateOnly? Newest() => lake.PublishedDays(MrpTable.Name) is [DateOnly day, ..] ? day : null;

    /// <summary>
    /// What the buyers may have to act on: the lines (<see cref="Of"/>) and, of the blocked flights, those decided, which an
    /// approval did (<see cref="FlightApprovals"/>), their source <see cref="Flight"/>. Not the transfers (<see cref="SmartMrp.Transfer"/>).
    /// </summary>
    internal DataFrame? ForBuyers(DateOnly day)
    {
        if (Of(day) is not DataFrame every) return null;
        // What another warehouse sends is no buyer's to order.
        DataFrame lines;
        using (every) lines = every.Filter(Col(nameof(ProposedOrder.Plan)) != Lit(SmartMrp.Transfer));
        using DataFrame? flights = Flights(day);
        if (flights == null || flights.IsEmpty) return lines;
        using (lines)
        using (DataFrame whole = Whole(flights, Flight))
        using (DataFrame decided = Decided(whole, day, Version(day)!.Value))
        using (DataFrame ordered = decided.Filter(Col("DecisionId").IsNotNull()))
        using (DataFrame alike = ordered.Select([.. lines.Columns.Select(c => (IntoExprColumn)Col(c))]))
            return DataFrame.Concat([lines, alike]);
    }

    /// <summary>The standard costs (IIM) of these items, those that have one.</summary>
    internal Dictionary<string, double> Costs(string[] items)
    {
        if (!lake.Has("IIM")) return [];
        using DataFrame masters = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "ISCST");
        return masters.AsQueryable<ItemCost>().Where(c => items.Contains(c.ITEMNUM) && c.ISCST != null).ToList().DistinctBy(c => c.ITEMNUM).ToDictionary(c => c.ITEMNUM, c => c.ISCST!.Value);
    }

    /// <summary>What a piece of each item weighs and takes up, as the day's plan kept it (ITEM_CARGO); none where it kept none.</summary>
    internal Dictionary<string, ItemVolume> Volumes(DateOnly day)
    {
        using DataFrame? rows = lake.Published(Cargo.Name, day);
        return rows == null ? [] : rows.AsQueryable<ItemVolume>().ToList().DistinctBy(v => v.ITEMNUM).ToDictionary(v => v.ITEMNUM);
    }

    /// <summary>The source of a line that is an approved flight.</summary>
    public const string Flight = "Flight";

    /// <summary>SmartMRP's lines by sea that the consolidation replaced, each saying by what: not to be decided on. Null where the day is not published.</summary>
    public DataFrame? Replaced(DateOnly day) => Version(day) == null ? null : Lines(day, replaced: true);

    /// <summary>
    /// <paramref name="day"/>'s published lines, each with the columns of its current decision (null where none) and
    /// <see cref="Stale"/>: whether it was made on an earlier version of the plan. Null where the day is not published.
    /// </summary>
    public DataFrame? Of(DateOnly day)
    {
        if (Version(day) is not long version) return null;
        using DataFrame plan = Lines(day);
        return Decided(plan, day, version);
    }

    /// <summary>The lines of <paramref name="plan"/> with their current decisions.</summary>
    private DataFrame Decided(DataFrame plan, DateOnly day, long version)
    {
        using DataFrame current = decisions.Decisions(day);
        using DataFrame decided = current.Drop("PlanDate");
        using DataFrame joined = plan.Join(decided, MrpTable.Key, JoinType.Left, maintainOrder: JoinMaintainOrder.Left);
        return joined.WithColumns((Col("Snapshot").IsNotNull() & (Col("Snapshot") != Lit(version))).Alias(Stale));
    }

    /// <summary>
    /// Records decisions on lines of one day's plan as <see cref="Decide"/> does, the plan read once: all of them, or none
    /// where one is refused.
    /// </summary>
    public DecisionsOutcome DecideAll(DateOnly day, IReadOnlyList<DecisionRequest> requests, long? seen, string decidedBy)
    {
        if (requests.FirstOrDefault(r => r.Line.PlanDate != day) is DecisionRequest other)
            throw new ArgumentException($"The decisions are on the plan of {day:yyyy-MM-dd}, not {other.Line.PlanDate:yyyy-MM-dd}.", nameof(requests));
        if (Version(day) is not long version) return new([], DecisionRefusal.NotPublished, $"No published plan exists for {day:yyyy-MM-dd}.");
        if (seen is long s && s != version) return new([], DecisionRefusal.Republished, $"The plan of {day:yyyy-MM-dd} has been republished. Reload it and try again.");
        using DataFrame plan = Lines(day);
        Dictionary<PlanLineKey, long> recommended = plan.AsQueryable<PlanLine>().ToList()
            .ToDictionary(l => new PlanLineKey(day, l.ITEMNUM, l.Warehouse, l.VendorCode, l.TransportMode), l => l.OrderQty);
        List<(DecisionRequest, long)> made = [];
        foreach (DecisionRequest request in requests)
        {
            PlanLineKey key = request.Line;
            if (!recommended.TryGetValue(key, out long quantity))
                return new([], DecisionRefusal.NoSuchLine, $"The plan of {day:yyyy-MM-dd} contains no order line {key.ITEMNUM} {key.Warehouse} {key.VendorCode} {key.TransportMode}.");
            if (decisions.Check(request, quantity) is string broken) return new([], DecisionRefusal.Invalid, $"{key.ITEMNUM}: {broken}");
            made.Add((request, quantity));
        }
        return new(decisions.Record(made, version, decidedBy));
    }

    /// <summary>
    /// Records a decision on a published line of the plan version <paramref name="seen"/> (null: whatever is published
    /// now), by <paramref name="decidedBy"/>; the quantity recommended is the plan's, not the asker's.
    /// </summary>
    public DecisionOutcome Decide(DecisionRequest request, long? seen, string decidedBy)
    {
        PlanLineKey key = request.Line;
        if (Version(key.PlanDate) is not long version)
            return new(null, DecisionRefusal.NotPublished, $"No published plan exists for {key.PlanDate:yyyy-MM-dd}.");
        if (seen is long s && s != version)
            return new(null, DecisionRefusal.Republished, $"The plan of {key.PlanDate:yyyy-MM-dd} has been republished. Reload it and try again.");

        using DataFrame plan = Lines(key.PlanDate);
        long[] recommended = [.. Recommended(plan.AsQueryable<PlanLine>(), key)];
        if (recommended.Length == 0)
        {
            using DataFrame replaced = Lines(key.PlanDate, replaced: true);
            string? by = replaced.AsQueryable<ReplacedLine>()
                .Where(l => l.ITEMNUM == key.ITEMNUM && l.Warehouse == key.Warehouse && l.VendorCode == key.VendorCode && l.TransportMode == key.TransportMode)
                .Select(l => l.ReplacedBy).ToList().FirstOrDefault();
            return new(null, DecisionRefusal.NoSuchLine,
                $"The plan of {key.PlanDate:yyyy-MM-dd} has no line {key.ITEMNUM} {key.Warehouse} {key.VendorCode} {key.TransportMode}{(by == null ? "" : $" open for decision; it was replaced by {by}")}.");
        }
        if (decisions.Check(request, recommended[0]) is string broken) return new(null, DecisionRefusal.Invalid, broken);
        return new(decisions.Record(request, version, recommended[0], decidedBy), null, null);
    }
}
