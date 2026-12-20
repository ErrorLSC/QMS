using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Demand;
using QMS.Core.Runs;
using QMS.Core.Storage;

namespace QMS.Core.Decisions;

/// <summary>How big a plan is: the lines it orders now, what they are worth, and what its forecast of four weeks is worth, at standard cost.</summary>
public sealed record PlanSize(int Lines, double Ordered, double Forecast);

/// <summary>The plan that waits in the draft, beside the one published before it.</summary>
public sealed record PlanWaiting(ReleaseCase Case, PlanSize Size, DateOnly? Before, PlanSize? Earlier);

/// <summary>
/// What an approver is asked and answers: flights, large orders, the plan that waits with a history in doubt. For the pages
/// and the API alike; whoever asks is checked here.
/// </summary>
public sealed class ApprovalDesk(PlanLake lake, Worklist worklist, FlightApprovals flights, OrderApprovals large, PlanReleases releases, Approvers approvers, InactiveItems inactive, RunDesk runs)
{
    /// <summary>
    /// Why they may not record this answer, else null: an approver may give their own, whatever their role; what another
    /// was asked or wrote is recorded by who may ask. The record tells the two apart: who answered is who recorded it, or is not.
    /// </summary>
    public string? Barred(Person by, long approver, string? state) => IsOwn(by, approver, state) ? null : by.Lacks(Right.AskApproval);

    private bool IsOwn(Person by, long approver, string? state) => state != Approval.Asked && approvers.All().Any(a => a.Id == approver && by.Is(a.Email));

    /// <summary>What the record says the approver wrote: their own answer needs no words.</summary>
    private string? Said(Person by, long approver, string state, string? note) => string.IsNullOrWhiteSpace(note) && IsOwn(by, approver, state) ? "Decision recorded in QMS." : note;

    /// <summary>The day's flights that need an approval, those not asked for first, the most pieces it is sooner for before; null where it is not published.</summary>
    public (long Version, List<FlightCase> Cases)? Flights(DateOnly day) => flights.Cases(day);

    /// <summary>Records one request or answer for several flights, on the plan version <paramref name="seen"/>; what is wrong with it, else null.</summary>
    public (DecisionRefusal? Refusal, string? Message) Answer(Person by, BatchRequest answer, long? seen)
    {
        if (Barred(by, answer.ApproverId, answer.State) is string no) return (DecisionRefusal.Invalid, no);
        var (_, refusal, message) = flights.RecordAll(answer with { Note = Said(by, answer.ApproverId, answer.State, answer.Note) }, seen, by.Login);
        return (refusal, message);
    }

    /// <summary>Records that a flight is not worth asking for, on the plan version <paramref name="seen"/>; what is wrong with it, else null.</summary>
    public (DecisionRefusal? Refusal, string? Message) Drop(Person by, PlanLineKey line, string reason, string? note, long? seen)
    {
        if (by.Lacks(Right.Orders) is string no) return (DecisionRefusal.Invalid, no);
        var (_, refusal, message) = flights.Drop(line, reason, note, seen, by.Login);
        return (refusal, message);
    }

    /// <summary>The day's orders too large for the buyers without an approval, and the yen that is large above; null where the day is not published.</summary>
    public (List<LargeOrder> Orders, long Above)? Large(DateOnly day) => large.Of(day) is List<LargeOrder> orders ? (orders, large.Above) : null;

    /// <summary>Records one request or answer for several large orders, each at the quantity seen; what is wrong with it, else null.</summary>
    public (DecisionRefusal? Refusal, string? Message) Answer(Person by, OrderBatch answer) => Barred(by, answer.ApproverId, answer.State) is string no
        ? (DecisionRefusal.Invalid, no) : large.Record(answer with { Note = Said(by, answer.ApproverId, answer.State, answer.Note) }, by.Login);

    /// <summary>The plan that waits in the draft, whether it may be published, and how big it is beside the one published before; null where none waits.</summary>
    public PlanWaiting? NextPlan()
    {
        if (runs.Ready() is not { Day: DateOnly day }) return null;
        DateOnly? before = worklist.Newest();
        return new(releases.Of(Store(day)), Size(day, PlanLake.Draft), before, before is DateOnly b ? Size(b, PlanLake.Tag(b)) : null);
    }

    /// <summary>Records an approver asked to release the plan of <paramref name="day"/>, or their answer; what is wrong with it, else null.</summary>
    /// <param name="seen">The doubts read (<see cref="ReleaseCase.Subject"/>): others since are not answered unseen.</param>
    public (DecisionRefusal? Refusal, string? Message) Release(Person by, DateOnly day, string seen, string state, long approver, DateOnly on, string? note)
    {
        if (Barred(by, approver, state) is string no) return (DecisionRefusal.Invalid, no);
        if (runs.Ready()?.Day != day) return (DecisionRefusal.NotPublished, $"No draft of {day:yyyy-MM-dd} is awaiting publication.");
        LakeStore store = Store(day);
        string? refused = releases.Record(store, state, approver, on, Said(by, approver, state, note), by.Login, seen).Message;
        return refused == null ? (null, null) : (releases.Of(store).Subject != seen ? DecisionRefusal.Republished : DecisionRefusal.Invalid, refused);
    }

    /// <summary>The lake as a run of <paramref name="day"/> reads it: the draft where there is one, the items planning leaves out aside.</summary>
    private LakeStore Store(DateOnly day) => new(lake, new LakeWarehouse(lake), day) { Inactive = inactive.Now() };

    private sealed record Ordered(string ITEMNUM, long OrderQty);

    private sealed record Foreseen(string ITEMNUM, double Forecast_monthly);

    /// <summary>What a plan orders now and forecasts for four weeks, at standard cost.</summary>
    private PlanSize Size(DateOnly day, string reference)
    {
        DataFrame? Rows(string table) => lake.Has(table) && lake.Current(table, reference) is string at && lake.SnapshotOf(table, at) != null ? lake.ReadDay(table, day, at) : null;
        using DataFrame? orders = Rows(MrpTable.Name), forecasts = Rows(ForecastTable.Name);
        using DataFrame masters = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "ISCST");
        Dictionary<string, double> costs = masters.AsQueryable<ItemCost>().ToList().DistinctBy(c => c.ITEMNUM).ToDictionary(c => c.ITEMNUM, c => c.ISCST ?? 0);
        List<Ordered> lines = orders?.AsQueryable<Ordered>().ToList() ?? [];
        return new(lines.Count, lines.Sum(l => l.OrderQty * costs.GetValueOrDefault(l.ITEMNUM)), (forecasts?.AsQueryable<Foreseen>().ToList() ?? []).Sum(f => f.Forecast_monthly * costs.GetValueOrDefault(f.ITEMNUM)));
    }
}
