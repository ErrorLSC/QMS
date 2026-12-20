using QMS.Core.Accounts;

namespace QMS.Core.Scenarios;

/// <summary>The changes published scenarios ask of the ERP: for the pages and the API alike, whoever asks is checked here.</summary>
public sealed class RequestDesk(ChangeRequests requests)
{
    /// <summary>The oldest first: those the ERP has still to take, or the <paramref name="settled"/> too.</summary>
    public List<ChangeRequest> List(bool settled = false) => requests.List(state: settled ? null : ChangeRequests.Pending);

    /// <summary>Asks no longer for a change the ERP has not taken.</summary>
    public string? Withdraw(Person by, long id, string? reason, string? note) => by.Lacks(Right.Requests) ?? Asked.Try(() => requests.Withdraw(id, by.Login, note, reason));
}
