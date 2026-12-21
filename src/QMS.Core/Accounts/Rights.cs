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
    /// <summary>To say which bin codes are no bins, and how big bins are.</summary>
    Bins,
    /// <summary>To publish a scenario as the plan.</summary>
    Publish,
    /// <summary>To end early what a scenario left in force.</summary>
    EndInForce,
    /// <summary>To keep the standing route priorities, which every later plan takes.</summary>
    Priorities,
    /// <summary>To run the planning chain, and to discard the draft it left.</summary>
    Run,
    /// <summary>To run a backtest; what it found is for everyone to see.</summary>
    Backtest,
    /// <summary>To keep the lists of reasons, and the words of the exceptions' causes.</summary>
    Reasons,
    /// <summary>To make accounts, give them roles and retire them.</summary>
    Accounts,
    /// <summary>To import the warehouse's data.</summary>
    Import,
    /// <summary>To say who may approve what, and how large an order needs it.</summary>
    Approvers,
    /// <summary>To say from where missing or old data are marked.</summary>
    DataLimits,
    /// <summary>To keep the freight tariffs: the lanes' charges and the units they charter.</summary>
    Freight,
    /// <summary>To adopt the safety stock's calibration factors a backtest offers, and to end them.</summary>
    Calibration,
    /// <summary>To rank the customer types, which demand is served by where supply falls short.</summary>
    DemandPriorities,
    /// <summary>To keep the shipments that went: import them and their packing lists, enter them, and enter their charges.</summary>
    Shipments,
}

/// <summary>Someone signed in: <paramref name="Login"/>, their e-mail, is who did it in every record; the name is for people to read.</summary>
public sealed record Person(string Login, string Name, Role Role)
{
    /// <summary>Whose sign-in is no longer good: they may nothing.</summary>
    public static readonly Person Nobody = new("", "", Role.Viewer);

    public bool May(Right right) => Login != "" && Role >= Rights.Least(right);

    /// <summary>Why they may not, else null.</summary>
    public string? Lacks(Right right) => May(right) ? null : Login == "" ? "Your session has ended. Please sign in again." : $"You are not authorized to {Rights.Said(right)}. Required role: {Rights.Least(right)}.";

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
        Right.Scenarios or Right.Orders or Right.AskApproval or Right.Requests or Right.Items or Right.Bins or Right.Shipments => Role.Planner,
        Right.Publish or Right.EndInForce or Right.Priorities or Right.Run or Right.Backtest or Right.Reasons or Right.Freight or Right.Calibration or Right.DemandPriorities => Role.Manager,
        Right.Import or Right.Accounts or Right.Approvers or Right.DataLimits => Role.Admin,
        _ => throw new ArgumentOutOfRangeException(nameof(right), right, null),
    };

    internal static string Said(Right right) => right switch
    {
        Right.Scenarios => "edit scenarios",
        Right.Orders => "manage orders and loadings",
        Right.AskApproval => "request approvals or record responses",
        Right.Requests => "withdraw ERP change requests",
        Right.Items => "exclude or reinstate items",
        Right.Bins => "manage bin codes and sizes",
        Right.Reasons => "manage reason codes and exception texts",
        Right.Priorities => "manage route priorities",
        Right.Publish => "publish plans",
        Right.EndInForce => "end active overrides",
        Right.Run => "run or discard plans",
        Right.Backtest => "run backtests",
        Right.Import => "import data",
        Right.Accounts => "manage accounts",
        Right.Approvers => "manage approvers",
        Right.DataLimits => "change the data check limits",
        Right.Freight => "manage freight tariffs",
        Right.Calibration => "adopt safety stock calibration",
        Right.DemandPriorities => "rank customer types",
        Right.Shipments => "manage shipments",
        _ => throw new ArgumentOutOfRangeException(nameof(right), right, null),
    };
}
