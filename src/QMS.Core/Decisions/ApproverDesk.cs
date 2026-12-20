using System.Globalization;
using QMS.Core.Accounts;

namespace QMS.Core.Decisions;

/// <summary>What someone may approve, as it is given: a limit in yen left out is nothing of that kind.</summary>
public sealed record ApproverTerms(string Email, string Name, string Title, long? FlightsLimit = null, long? OrdersLimit = null, bool Releases = false);

/// <summary>
/// Who may approve what, and how large an order needs it: kept by an administrator, for the pages and the API alike. Whoever
/// asks is checked here, not where the question comes from.
/// </summary>
public sealed class ApproverDesk(Approvers approvers, OrderApprovals orders)
{
    /// <summary>The approvers: for everyone, so that they know whom to ask.</summary>
    public List<Approver> List(bool retired = false) => approvers.All(retired);

    /// <summary>The yen of replenishment above which an order needs an approval.</summary>
    public long Above => orders.Above;

    /// <summary>What was changed of them, the newest first; or why one may not see it.</summary>
    public (List<ApproverEvent> Events, string? Refusal) Events(Person by) => by.Lacks(Right.Approvers) is string no ? ([], no) : (approvers.Events(), null);

    /// <summary>Adds an approver, or gives the one of that e-mail these terms in place of what they had; one retired comes back.</summary>
    public (Approver? Saved, string? Refusal) Save(Person by, ApproverTerms terms)
    {
        if (by.Lacks(Right.Approvers) is string no) return (null, no);
        Approver? saved = null;
        string? refusal = Try(() => saved = approvers.Save(by.Login, terms.Email ?? "", terms.Name ?? "", terms.Title ?? "", terms.FlightsLimit ?? 0, terms.FlightsLimit != null, terms.Releases, terms.OrdersLimit));
        return (saved, refusal);
    }

    /// <summary>Retires an approver: asked no more, what they answered stays.</summary>
    public string? Retire(Person by, string email) => by.Lacks(Right.Approvers) ?? Try(() => approvers.Retire(by.Login, email));

    public string? SetAbove(Person by, long yen) => by.Lacks(Right.Approvers) ?? Try(() => { if (yen != orders.Above) orders.Set(yen, by.Login); });

    /// <summary>The terms an approver has, to change some of them.</summary>
    public static ApproverTerms Terms(Approver a) => new(a.Email, a.Name, a.Title, a.Flights ? a.AmountLimit : null, a.OrdersLimit, a.Releases);

    /// <summary>What they may approve, in words.</summary>
    public static string Say(Approver a) => string.Join(", ", new[]
    {
        a.Flights ? string.Create(CultureInfo.InvariantCulture, $"Air freight up to ¥{a.AmountLimit:N0}") : null,
        a.OrdersLimit is long o ? string.Create(CultureInfo.InvariantCulture, $"orders up to ¥{o:N0}") : null, a.Releases ? "plan approval" : null,
    }.Where(r => r != null));

    private static string? Try(Action work)
    {
        try { work(); return null; }
        catch (ArgumentException e) { return e.ParamName is string p ? e.Message.Replace($" (Parameter '{p}')", "") : e.Message; }
    }
}
