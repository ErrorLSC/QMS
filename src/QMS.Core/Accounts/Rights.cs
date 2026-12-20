namespace QMS.Core.Accounts;

/// <summary>What someone is to QMS. Each may do what the one before may, and more.</summary>
public enum Role
{
    /// <summary>Looks and downloads, and changes nothing.</summary>
    Viewer,
    /// <summary>Plans: scenarios, orders, loadings, what approvers answered.</summary>
    Planner,
    /// <summary>Puts plans into force, and ends what is in force.</summary>
    Manager,
    /// <summary>Keeps the accounts.</summary>
    Admin,
}

/// <summary>What may be done, named by the act.</summary>
public enum Right
{
    /// <summary>To try plans out: make scenarios, fill them in, run them, give them up.</summary>
    Scenarios,
    /// <summary>To decide on the orders proposed and place others, and to settle loadings.</summary>
    Orders,
    /// <summary>To ask approvers, and to record what they answered by e-mail.</summary>
    AskApproval,
    /// <summary>To ask the ERP no longer for a change.</summary>
    Requests,
    /// <summary>To leave items out of planning, and take them back.</summary>
    Items,
    /// <summary>To publish a scenario as the plan.</summary>
    Publish,
    /// <summary>To end early what a scenario left in force.</summary>
    EndInForce,
    /// <summary>To keep the lists of reasons.</summary>
    Reasons,
    /// <summary>To make accounts, give them roles and retire them.</summary>
    Accounts,
    /// <summary>To say who may approve what, and how large an order needs it.</summary>
    Approvers,
}

/// <summary>Someone signed in: <paramref name="Login"/>, their e-mail, is who did it in every record; the name is for people to read.</summary>
public sealed record Person(string Login, string Name, Role Role)
{
    /// <summary>Whose sign-in is no longer good: they may nothing.</summary>
    public static readonly Person Nobody = new("", "", Role.Viewer);

    public bool May(Right right) => Login != "" && Role >= Rights.Least(right);

    /// <summary>Why they may not, else null.</summary>
    public string? Lacks(Right right) => May(right) ? null : Login == "" ? "You are no longer signed in: sign in again." : $"You may not {Rights.Said(right)}: that takes {(Rights.Least(right) == Role.Admin ? "an" : "a")} {Rights.Least(right).ToString().ToLowerInvariant()}.";

    /// <summary>Whether this is the one an e-mail address is of.</summary>
    public bool Is(string? email) => Login != "" && email != null && string.Equals(Login, email.Trim(), StringComparison.OrdinalIgnoreCase);
}

/// <summary>Which role each right takes: the one place it is said, for the pages and the API alike.</summary>
/// <remarks>To approve is no right of a role: who may approve what, and up to how much, is kept with the approvers (<see cref="Decisions.Approvers"/>).</remarks>
public static class Rights
{
    /// <summary>The least role that has the right.</summary>
    public static Role Least(Right right) => right switch
    {
        Right.Scenarios or Right.Orders or Right.AskApproval or Right.Requests or Right.Items => Role.Planner,
        Right.Publish or Right.EndInForce or Right.Reasons => Role.Manager,
        _ => Role.Admin,
    };

    internal static string Said(Right right) => right switch
    {
        Right.Scenarios => "work on scenarios",
        Right.Orders => "decide on orders and loadings",
        Right.AskApproval => "ask approvers or record their answers",
        Right.Requests => "withdraw a change asked of the ERP",
        Right.Items => "leave items out of planning or take them back",
        Right.Reasons => "change the reasons",
        Right.Publish => "publish a plan",
        Right.EndInForce => "end what is in force",
        Right.Accounts => "keep the accounts",
        _ => "say who approves what",
    };
}
