using Microsoft.Data.Sqlite;
using QMS.Core.Accounts;
using QMS.Core.Decisions;

namespace QMS.Tests;

public sealed class AccountTests : IDisposable
{
    private const string Ada = "ada@example.org", Secret = "a long enough one";

    private readonly string _root = Directory.CreateTempSubdirectory("qms-accounts-").FullName;

    private string File => Path.Combine(_root, "overrides.db");
    private AccountStore Accounts => new(File);

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_root, recursive: true);
    }

    private Account Made(string email = Ada, Role role = Role.Admin, bool mustChange = false)
    {
        Accounts.Save(email, "Ada", role, "test");
        return Accounts.SetPassword(email, Secret, mustChange, "test");
    }

    [Fact]
    public void An_account_signs_in_with_its_password_alone_and_the_file_keeps_neither_password_nor_token()
    {
        Made();
        string token = Accounts.NewToken(Ada, "test");
        Assert.Equal(Ada, Accounts.SignIn(" Ada@Example.org ", Secret).Account!.Email);
        Assert.NotNull(Accounts.Find(Ada)!.LastSignIn);
        // The same words whether there is such an account or not.
        Assert.Equal(Accounts.SignIn(Ada, "another one entirely").Refusal, Accounts.SignIn("nobody@example.org", Secret).Refusal);
        Assert.Null(Accounts.SignIn(Ada, "").Account);
        Assert.Equal(Ada, Accounts.OfToken(token)!.Email);
        Assert.Null(Accounts.OfToken(token + "0"));

        using SqliteConnection connection = new OverridesFile(File).Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "SELECT password || ' ' || token FROM account";
        string kept = (string)command.ExecuteScalar()!;
        Assert.DoesNotContain(Secret, kept);
        Assert.DoesNotContain(token[4..], kept);
        Assert.StartsWith("pbkdf2-sha256$600000$", kept);
    }

    [Fact]
    public void Five_wrong_passwords_in_a_row_close_an_account_for_a_while_even_to_the_right_one()
    {
        Made();
        DateTime now = DateTime.UtcNow;
        for (int i = 0; i < 4; i++) Assert.Null(Accounts.SignIn(Ada, "wrong wrong wrong", now).Account);
        Assert.NotNull(Accounts.SignIn(Ada, Secret, now).Account); // in a row: it begins again
        for (int i = 0; i < 5; i++) Accounts.SignIn(Ada, "wrong wrong wrong", now);
        Assert.Null(Accounts.SignIn(Ada, Secret, now.AddMinutes(14)).Account);
        Assert.NotNull(Accounts.SignIn(Ada, Secret, now.AddMinutes(16)).Account);
    }

    [Fact]
    public void Another_password_is_another_stamp_and_one_given_by_someone_else_is_to_be_changed()
    {
        Account given = Made(mustChange: true);
        Assert.True(given.MustChange);
        Assert.Null(Accounts.ChangePassword(Ada, "not the one", "another long one").Account);
        Assert.Contains("at least 10 characters", Accounts.ChangePassword(Ada, Secret, "short").Refusal);
        Assert.Contains("must differ from", Accounts.ChangePassword(Ada, Secret, Secret).Refusal);
        Account own = Accounts.ChangePassword(Ada, Secret, "another long one").Account!;
        Assert.False(own.MustChange);
        Assert.NotEqual(given.Stamp, own.Stamp);
        Assert.Null(Accounts.SignIn(Ada, Secret).Account);
    }

    [Fact]
    public void A_retired_account_does_nothing_more_and_comes_back_without_its_password_and_an_administrator_is_always_left()
    {
        Made();
        Assert.Contains("only administrator", Assert.Throws<ArgumentException>(() => Accounts.Retire(Ada, "test")).Message);
        Assert.Throws<ArgumentException>(() => Accounts.Save(Ada, "Ada", Role.Planner, "test"));
        Made("bo@example.org");
        string token = Accounts.NewToken(Ada, "test");
        Assert.True(Accounts.Retire(Ada, "bo@example.org"));
        Assert.False(Accounts.Retire(Ada, "bo@example.org"));
        Assert.Null(Accounts.Find(Ada));
        Assert.Null(Accounts.SignIn(Ada, Secret).Account);
        Assert.Null(Accounts.OfToken(token));
        Assert.False(Accounts.Save(Ada, "Ada", Role.Viewer, "bo@example.org").HasPassword);
        Assert.Equal(["reactivated: Ada, Viewer", "deactivated", "API token created", "password reset", "created: Ada, Admin"], Accounts.Events(Ada).Select(e => e.What == "password changed" ? "password reset" : e.What));
        Assert.Equal("bo@example.org", Accounts.Events(Ada)[0].By);
    }

    [Fact]
    public void Each_role_may_what_the_one_before_may_and_more()
    {
        Right[] May(Role role) => [.. Enum.GetValues<Right>().Where(new Person(Ada, "Ada", role).May)];
        Assert.Empty(May(Role.Viewer));
        Right[] planner = [Right.Scenarios, Right.Orders, Right.AskApproval, Right.Requests, Right.Items, Right.Bins, Right.Shipments];
        Assert.Equal(planner, May(Role.Planner));
        Assert.Equal([.. planner, Right.Publish, Right.EndInForce, Right.Priorities, Right.Run, Right.Backtest, Right.Reasons, Right.Freight, Right.Calibration, Right.DemandPriorities],
            May(Role.Manager).OrderBy(r => Array.IndexOf(planner, r) is int i and >= 0 ? i : planner.Length));
        Assert.Equal(Enum.GetValues<Right>(), May(Role.Admin));
        Assert.All(Enum.GetValues<Right>(), r => Assert.Contains("Please sign in again", Person.Nobody.Lacks(r)));
    }
}
