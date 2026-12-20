using System.Globalization;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Core.Decisions;

/// <summary>A day's plan and whether it may be published: what is in doubt of its history, and how the question stands.</summary>
/// <param name="Earlier">The last answer was about other doubts: the data changed since, and it is to be asked again.</param>
public sealed record ReleaseCase(DateOnly Day, IReadOnlyList<DemandAlert> Doubts, string State, ApprovalAnswer? Answer, bool Earlier)
{
    /// <summary>Not to be published: the history is in doubt, and nobody entitled to has approved it.</summary>
    public bool Held => Doubts.Count > 0 && State != Approval.Approved;

    /// <summary>What an approval is of: these doubts, with their numbers. The same data planned again are the same question.</summary>
    public string Subject => PlanReleases.Subject(Doubts);
}

/// <summary>
/// The exceptions to the rule that a plan made of a history in doubt (<see cref="DemandAlerts.Doubts"/>) is not published:
/// orders would be placed on it. Asked and answered as the flights are (<see cref="Approval"/>).
/// </summary>
public sealed class PlanReleases(string? overrides)
{
    /// <summary>The doubts in words that tell them apart, numbers and all.</summary>
    public static string Subject(IReadOnlyList<DemandAlert> doubts) => string.Join("; ", doubts
        .OrderBy(d => d.Kind, StringComparer.Ordinal).ThenBy(d => d.Warehouse, StringComparer.Ordinal)
        .Select(d => string.Create(CultureInfo.InvariantCulture, $"{d.Kind}{(d.Warehouse == "" ? "" : " " + d.Warehouse)} {d.Recent:0.#}/{d.Usual:0.#}")));

    /// <summary>
    /// The plan of the store's day on its branch. Its doubts are those its run found, and those of the orders as they are
    /// in the lake now: a step run alone, after an import that lost some, has not looked for them.
    /// </summary>
    public ReleaseCase Of(LakeStore store)
    {
        List<DemandAlert> doubts = Found(store);
        if (store.Lake.Has("DEMANDHISTORY_RAW"))
            doubts.AddRange(DemandAlerts.Doubts(store, store.AsOf).Where(d => !doubts.Any(f => (f.Kind, f.Warehouse) == (d.Kind, d.Warehouse))));
        if (doubts.Count == 0) return new(store.AsOf, [], Approval.Open, null, false);
        ApprovalAnswer? last = overrides == null ? null : new ApprovalLog(overrides, ApprovalLog.Release).Of(store.AsOf).LastOrDefault();
        bool earlier = last != null && last.Subject != Subject(doubts);
        return new(store.AsOf, doubts, last == null || earlier ? Approval.Open : last.State, last, earlier);
    }

    private static List<DemandAlert> Found(LakeStore store)
    {
        string reference = store.Lake.Current(DemandAlerts.Name, store.Branch);
        if (!store.Lake.Has(DemandAlerts.Name) || store.Lake.LatestDay(DemandAlerts.Name, store.AsOf, reference) != store.AsOf) return [];
        using DataFrame alerts = store.Lake.ReadDay(DemandAlerts.Name, store.AsOf, reference);
        return alerts.AsQueryable<DemandAlert>().Where(a => a.ITEMNUM == "").ToList();
    }

    /// <summary>
    /// Records that an approver was asked of the plan, or their answer; what is wrong with it, else null. An approval
    /// says why: what they wrote.
    /// </summary>
    /// <param name="seen">The doubts the planner read (<see cref="ReleaseCase.Subject"/>); null: whatever they are now.</param>
    public (ApprovalAnswer? Answer, string? Message) Record(LakeStore store, string state, long approver, DateOnly on, string? note, string by, string? seen = null, DateTime? at = null)
    {
        if (overrides == null) return (null, "There is no planners' file to record it in: [overrides] path in the settings.");
        DateTime now = at ?? DateTime.UtcNow;
        if (Approval.Broken(state, on, now) is string broken) return (null, broken);
        note = string.IsNullOrWhiteSpace(note) ? null : note.Trim();
        if (state == Approval.Approved && note == null) return (null, Approval.Unsaid);
        ReleaseCase found = Of(store);
        if (found.Doubts.Count == 0) return (null, $"Nothing is in doubt of the plan of {store.AsOf:yyyy-MM-dd}: it needs no approval.");
        if (seen != null && seen != found.Subject) return (null, "The data changed since: read it again.");
        if (state == Approval.Asked && found.State == Approval.Approved) return (null, "It is approved already: record that it was declined to take it back.");
        if (new Approvers(overrides).OfReleases().FirstOrDefault(a => a.Id == approver) is not Approver who)
            return (null, "Say who was asked: an approver who may release a plan and is not retired (qms approver save --releases).");
        // Who asked last, whatever was answered since.
        string? asker = new ApprovalLog(overrides, ApprovalLog.Release).Of(store.AsOf).LastOrDefault(a => a.State == Approval.Asked && a.Subject == found.Subject)?.RecordedBy;
        if (Approval.Own(state, who, asker, "asked for it themselves") is string own) return (null, own);
        return (new ApprovalLog(overrides, ApprovalLog.Release).Insert(store.AsOf, [new(found.Subject)], state, who, null, on, note, by, now)[0], null);
    }
}
