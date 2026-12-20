using QMS.Core.Accounts;
using QMS.Core.Decisions;

namespace QMS.Web;

/// <summary>An account as the page lists it, with what its holder may approve, if anything.</summary>
public sealed record AccountRow(Account Account, Approver? Approver);

/// <summary>What the Accounts page does, for an administrator.</summary>
public sealed class AccountDesk(AccountStore accounts, Approvers approvers)
{
    public (List<AccountRow> Rows, List<AccountEvent> Events, string? Refusal) List(Person by, bool retired)
    {
        if (by.Lacks(Right.Accounts) is string no) return ([], [], no);
        List<Approver> may = approvers.All();
        return ([.. accounts.All(retired).Select(a => new AccountRow(a, may.FirstOrDefault(m => a.Person.Is(m.Email))))], accounts.Events(), null);
    }

    /// <summary>Makes an account with a first password, which its holder is to change.</summary>
    public string? Add(Person by, string email, string name, Role role, string password) => Try(by, () =>
    {
        if (accounts.Find(email) != null) throw new ArgumentException($"An account for {email.Trim()} already exists.");
        if (password.Length < AccountStore.ShortestPassword) throw new ArgumentException($"The password must have at least {AccountStore.ShortestPassword} characters.");
        accounts.Save(email, name, role, by.Login);
        accounts.SetPassword(email, password, mustChange: true, by.Login);
    });

    public string? Change(Person by, string email, string name, Role role) => Try(by, () =>
    {
        if (accounts.Find(email) == null) throw new ArgumentException($"Account {email} does not exist.");
        accounts.Save(email, name, role, by.Login);
    });

    /// <summary>Gives a password in place of one forgotten, which its holder is to change.</summary>
    public string? Reset(Person by, string email, string password) => Try(by, () => accounts.SetPassword(email, password, mustChange: true, by.Login));

    public string? Retire(Person by, string email) => Try(by, () =>
    {
        if (by.Is(email)) throw new ArgumentException("You cannot deactivate your own account. Ask another administrator.");
        accounts.Retire(email, by.Login);
    });

    private static string? Try(Person by, Action work)
    {
        if (by.Lacks(Right.Accounts) is string no) return no;
        try { work(); }
        catch (ArgumentException e) { return e.ParamName is string p ? e.Message.Replace($" (Parameter '{p}')", "") : e.Message; }
        return null;
    }
}
