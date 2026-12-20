using QMS.Core.Runs;

namespace QMS.Core.Decisions;

/// <summary>Something that waits for an approval: to be asked for (<see cref="Approval.Open"/>), or asked and not answered (<see cref="Approval.Asked"/>).</summary>
/// <param name="Kind">One of <see cref="ApprovalInbox"/>'s kinds.</param>
/// <param name="Amount">What it comes to in yen; null for a plan.</param>
/// <param name="Approver">Who was asked, by name and e-mail, and when; null where nobody was yet.</param>
public sealed record WaitingApproval(string Kind, DateOnly Day, string? ITEMNUM, string? Description, string? Warehouse, long? Quantity, long? Amount, string State, string? Approver, string? ApproverEmail, DateOnly? AskedOn);

/// <summary>
/// Everything that waits for an approval, wherever it arose: the draft held, the large orders and the flights of the newest
/// plan. It is asked for and answered where it arose; a flight that helps nobody who waits is not counted until it is asked for.
/// </summary>
public sealed class ApprovalInbox(RunDesk runs, Worklist worklist, OrderApprovals orders, FlightApprovals flights)
{
    public const string Plan = "plan", Order = "order", Flight = "flight";

    /// <summary>Those asked for first, the longest asked before; then those to be asked for, the plan and the largest amounts first.</summary>
    public List<WaitingApproval> List()
    {
        List<WaitingApproval> found = [];
        if (runs.Pending() is { Held: true } plan && Waits(plan.State)) found.Add(Of(Plan, plan.Day, plan.State, plan.Answer));
        if (worklist.Newest() is DateOnly day)
        {
            found.AddRange((orders.Of(day) ?? []).Where(o => Waits(o.State))
                .Select(o => Of(Order, day, o.State, o.Answer) with { ITEMNUM = o.Line.ITEMNUM, Description = o.ITEMDESC, Warehouse = o.Line.Warehouse, Quantity = o.Quantity, Amount = o.Amount }));
            found.AddRange((flights.Cases(day)?.Cases ?? []).Where(c => c.WorthAsking || c.Row.State == Approval.Asked).Select(c =>
            {
                // What was asked for, where it was: fewer pieces than the plan's, perhaps.
                FlightAnswer? asked = c.Row.State == Approval.Asked ? c.Row.Answer : null;
                return new WaitingApproval(Flight, day, c.Row.Flight.ITEMNUM, c.Row.Flight.ITEMDESC, c.Row.Flight.Warehouse, asked?.Quantity ?? c.Row.Flight.OrderQty,
                    asked?.Amount ?? c.Row.Flight.Amount(c.Row.Flight.OrderQty), c.Row.State, asked?.ApproverName, asked?.ApproverEmail, asked?.On);
            }));
        }
        return [.. found.OrderBy(w => w.AskedOn ?? DateOnly.MaxValue).ThenBy(w => w.Kind != Plan).ThenByDescending(w => w.Amount)];
    }

    private static bool Waits(string state) => state is Approval.Open or Approval.Asked;

    private static WaitingApproval Of(string kind, DateOnly day, string state, ApprovalAnswer? answer)
    {
        ApprovalAnswer? asked = state == Approval.Asked ? answer : null;
        return new(kind, day, null, null, null, null, null, state, asked?.ApproverName, asked?.ApproverEmail, asked?.On);
    }
}
