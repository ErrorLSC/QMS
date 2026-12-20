using System.CommandLine;
using QMS.Core.Accounts;
using QMS.Core.Runs;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>`qms user`: who may sign in to the pages and ask the API, and as what, kept in the planners' file.</summary>
internal static class UserCommands
{
    public static Command User() => new("user", "The accounts of the pages and the API ([overrides] file): list, add or change, password, token, retire.")
    {
        List(), Save(), Password(), Token(), Retire(),
    };

    private static Command On(string name, string description, Argument[] arguments, Option[] options, Func<ParseResult, AccountStore, int> work)
    {
        Option<FileInfo?> config = Cli.Config();
        Command command = new(name, description);
        foreach (Argument a in arguments) command.Arguments.Add(a);
        foreach (Option o in options) command.Options.Add(o);
        command.Options.Add(config);
        command.SetAction(parsed =>
        {
            AccountStore accounts = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(config))));
            Cli.Title($"qms user {name}");
            try { return work(parsed, accounts); }
            catch (ArgumentException e)
            {
                AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(e.ParamName is string p ? e.Message.Replace($" (Parameter '{p}')", "") : e.Message)}");
                return 1;
            }
        });
        return command;
    }

    private static Argument<string> Email() => new("email") { Description = "the account's e-mail" };

    private static Command List()
    {
        Option<bool> all = new("--all") { Description = "the retired too" };
        return On("list", "The accounts and their roles.", [], [all], (parsed, accounts) =>
        {
            Table shown = Cli.Table(null, "Name", "E-mail", "Role", "Password", "API token", "Last signed in", "Retired");
            static string Day(DateTime? at) => at is DateTime t ? $"{t.ToLocalTime():yyyy-MM-dd HH:mm}" : "";
            foreach (Account a in accounts.All(parsed.GetValue(all)))
                shown.AddRow(Markup.Escape(a.Name), Markup.Escape(a.Email), a.Role.ToString(), !a.HasPassword ? "none yet" : a.MustChange ? "to be changed" : "yes", a.Token ? "yes" : "", Day(a.LastSignIn), Day(a.RetiredAt));
            AnsiConsole.Write(shown);
            return 0;
        });
    }

    private static Command Save()
    {
        Argument<string> email = Email();
        Option<string> name = new("--name") { Description = "their name", Required = true };
        Option<Role> role = new("--role") { Description = "viewer looks; planner plans; manager publishes too; admin keeps the accounts too", Required = true, HelpName = "viewer|planner|manager|admin" };
        return On("save", "Makes an account and asks for its password, or changes the name and role of the one there is; a retired one comes back.", [email], [name, role], (parsed, accounts) =>
        {
            Account a = accounts.Save(parsed.GetRequiredValue(email), parsed.GetRequiredValue(name), parsed.GetRequiredValue(role), Environment.UserName);
            AnsiConsole.MarkupLine($"[green]✔[/] {Markup.Escape(a.Name)}, {Markup.Escape(a.Email)}: {a.Role}.");
            return a.HasPassword ? 0 : Give(accounts, a.Email);
        });
    }

    private static Command Password()
    {
        Argument<string> email = Email();
        return On("password", "Gives an account another password, typed unseen (or read from the standard input). Whoever is signed in with the one before is signed out.", [email], [],
            (parsed, accounts) => Give(accounts, accounts.Find(parsed.GetRequiredValue(email))?.Email ?? throw new ArgumentException($"There is no account {parsed.GetRequiredValue(email)}.")));
    }

    private static int Give(AccountStore accounts, string email)
    {
        string? password;
        if (Console.IsInputRedirected) password = Console.ReadLine();
        else
        {
            password = AnsiConsole.Prompt(new TextPrompt<string>($"Password, {AccountStore.ShortestPassword} characters at least:").Secret(null));
            if (password != AnsiConsole.Prompt(new TextPrompt<string>("The same again:").Secret(null).AllowEmpty())) { AnsiConsole.MarkupLine("[red]✖[/] The two differ: no password was given (qms user password)."); return 1; }
        }
        accounts.SetPassword(email, password ?? "", mustChange: false, Environment.UserName);
        AnsiConsole.MarkupLine("[green]✔[/] The password is set.");
        return 0;
    }

    private static Command Token()
    {
        Argument<string> email = Email();
        Option<bool> end = new("--end") { Description = "take the token away" };
        return On("token", "A new token for a program that asks the API in the account's name, in place of the one before. It is shown once.", [email], [end], (parsed, accounts) =>
        {
            string which = parsed.GetRequiredValue(email);
            if (parsed.GetValue(end))
            {
                AnsiConsole.MarkupLine(accounts.EndToken(which, Environment.UserName) ? "[green]✔[/] The token is no longer good." : "[grey]It had no token.[/]");
                return 0;
            }
            Console.WriteLine(accounts.NewToken(which, Environment.UserName));
            AnsiConsole.MarkupLine("Keep it as a password is kept; it is not shown again. The API takes it as [cyan]Authorization: Bearer <token>[/].");
            return 0;
        });
    }

    private static Command Retire()
    {
        Argument<string> email = Email();
        return On("retire", "Retires an account: it signs in no more, open pages included, and its token ends. What it did stays.", [email], [], (parsed, accounts) =>
        {
            string which = parsed.GetRequiredValue(email);
            AnsiConsole.MarkupLine(accounts.Retire(which, Environment.UserName) ? $"[green]✔[/] {Markup.Escape(which)} retired." : $"[grey]{Markup.Escape(which)} was retired already.[/]");
            return 0;
        });
    }
}
