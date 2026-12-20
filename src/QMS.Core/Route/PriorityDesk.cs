using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Core.Route;

/// <summary>A route priority as it is given: of the routes a match names (a key left out matches any), and why: a reason of the list (<see cref="InputReasons.Priority"/>), a note, or both.</summary>
public sealed record PriorityTerms(long Priority, string? ItemNum = null, string? Warehouse = null, string? VendorCode = null, string? TransportMode = null, string? Reason = null, string? Note = null);

/// <summary>
/// The standing route priorities, kept by a manager: unlike a scenario's, every later run takes them, without a simulation
/// before. For the pages and the API alike, whoever asks is checked here.
/// </summary>
public sealed class PriorityDesk(PlanLake lake, RoutePriorities kept, InputReasons reasons)
{
    /// <summary>The priorities kept, those that count first.</summary>
    public List<KeptPriority> List() => kept.Kept();

    /// <summary>Those fed in from the ERP, which come before the ones kept.</summary>
    public IReadOnlyList<RoutePriority> FedIn() => new LakeStore(lake, new LakeWarehouse(lake), DateOnly.MaxValue).Priorities;

    /// <summary>Of those kept, the ones that say nothing, as one fed in is of the same routes.</summary>
    public HashSet<long> Hidden()
    {
        IReadOnlyList<RoutePriority> fed = FedIn();
        return [.. List().Where(k => RoutePriorities.Shadowed([.. fed, k.Priority]).Contains(k.Priority)).Select(k => k.Id)];
    }

    /// <summary>What was changed, the newest first; or why one may not see it.</summary>
    public (List<ChangeEntry> Events, string? Refusal) Events(Person by) => by.Lacks(Right.Priorities) is string no ? ([], no) : (kept.Events(), null);

    /// <summary>Sets the priority of the routes a match names, in place of the one it had; it counts from the next run on.</summary>
    public string? Set(Person by, PriorityTerms p) => by.Lacks(Right.Priorities) ?? Asked.Try(() =>
    {
        string why = reasons.Say(InputReasons.Priority, PlannersSql.Trimmed(p.Reason), p.Note) ?? throw new ArgumentException("A reason is required.");
        kept.Set(p.ItemNum, p.Warehouse, p.VendorCode, p.TransportMode, p.Priority, why, by.Login, new LakeWarehouse(lake));
    });

    /// <summary>Removes the priority of a match: from the next run on, its routes are ranked without it.</summary>
    public string? Remove(Person by, string? item, string? warehouse, string? vendor, string? mode) => by.Lacks(Right.Priorities) ?? Asked.Try(() =>
    {
        if (!kept.Unset(item, warehouse, vendor, mode, by.Login)) throw new ArgumentException("No such route priority exists.");
    });
}
