using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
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

/// <summary>A decision recorded, or why not.</summary>
public sealed record DecisionOutcome(LineDecision? Decision, DecisionRefusal? Refusal, string? Message);

/// <summary>
/// The lines planners decide on: a day's published SMART_MRP_ORDERS with each line's current decision. Only what is
/// published is decided on, never a draft.
/// </summary>
/// <remarks>
/// A day's plan version is the snapshot its tag (<see cref="PlanLake.Tag"/>) points at: a day is tagged each time it is
/// published, and publishing another day leaves it be, so decisions on one day do not go stale when the next is planned.
/// A decision is stale when the day was published again after it was made: the planner decided on another plan.
/// </remarks>
public sealed class Worklist(PlanLake lake, DecisionStore decisions)
{
    public const string Stale = "Stale";

    /// <summary>The columns of a plan line a decision needs.</summary>
    public sealed record PlanLine(string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, long OrderQty);

    /// <summary>The quantity <paramref name="plan"/> recommends for the line <paramref name="key"/>: none where it has no such line.</summary>
    public static IQueryable<long> Recommended(IQueryable<PlanLine> plan, PlanLineKey key) =>
        plan.Where(l => l.ITEMNUM == key.ITEMNUM && l.Warehouse == key.Warehouse && l.VendorCode == key.VendorCode && l.TransportMode == key.TransportMode)
            .Select(l => l.OrderQty);

    /// <summary>The reasons decisions gave, the retired too.</summary>
    internal List<Reason> Reasons() => decisions.Reasons(retired: true);

    /// <summary>The version of <paramref name="day"/>'s published plan; null where it has none.</summary>
    public long? Version(DateOnly day) => lake.SnapshotOf(MrpTable.Name, PlanLake.Tag(day));

    /// <summary>
    /// <paramref name="day"/>'s published lines, each with the columns of its current decision (null where none) and
    /// <see cref="Stale"/>: whether it was made on an earlier version of the plan. Null where the day is not published.
    /// </summary>
    public DataFrame? Of(DateOnly day)
    {
        if (Version(day) is not long version) return null;
        using DataFrame plan = lake.ReadDay(MrpTable.Name, day, PlanLake.Tag(day));
        using DataFrame current = decisions.Decisions(day);
        using DataFrame decided = current.Drop("PlanDate");
        using DataFrame joined = plan.Join(decided, MrpTable.Key, JoinType.Left, maintainOrder: JoinMaintainOrder.Left);
        return joined.WithColumns((Col("Snapshot").IsNotNull() & (Col("Snapshot") != Lit(version))).Alias(Stale));
    }

    /// <summary>
    /// Records a decision on a published line of the plan version <paramref name="seen"/> (null: whatever is published
    /// now), by <paramref name="decidedBy"/>; the quantity recommended is the plan's, not the asker's.
    /// </summary>
    public DecisionOutcome Decide(DecisionRequest request, long? seen, string decidedBy)
    {
        PlanLineKey key = request.Line;
        if (Version(key.PlanDate) is not long version)
            return new(null, DecisionRefusal.NotPublished, $"No plan of {key.PlanDate:yyyy-MM-dd} is published.");
        if (seen is long s && s != version)
            return new(null, DecisionRefusal.Republished, $"The plan of {key.PlanDate:yyyy-MM-dd} was published again since: read it again.");

        using DataFrame plan = lake.ReadDay(MrpTable.Name, key.PlanDate, PlanLake.Tag(key.PlanDate));
        long[] recommended = [.. Recommended(plan.AsQueryable<PlanLine>(), key)];
        if (recommended.Length == 0)
            return new(null, DecisionRefusal.NoSuchLine,
                $"The plan of {key.PlanDate:yyyy-MM-dd} has no line {key.ITEMNUM} {key.Warehouse} {key.VendorCode} {key.TransportMode}.");
        if (decisions.Check(request, recommended[0]) is string broken) return new(null, DecisionRefusal.Invalid, broken);
        return new(decisions.Record(request, version, recommended[0], decidedBy), null, null);
    }
}
