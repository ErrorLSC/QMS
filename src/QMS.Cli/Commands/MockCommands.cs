using System.CommandLine;
using QMS.Core.Decisions;
using QMS.Core.Storage;
using QMS.Mock;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>`qms mock`: a test environment of its own folder, an invented business to try everything on.</summary>
internal static class MockCommands
{
    public static Command Mock()
    {
        Argument<DirectoryInfo> folder = new("folder") { Description = "the environment's folder: its database, settings, lake and planners' file", HelpName = "folder" };
        Option<string?> asOf = new("--as-of") { Description = $"the last day of the data (default {MockSettings.Default.AsOf:yyyy-MM-dd}); they begin {MockSettings.Default.From:yyyy-MM-dd}", HelpName = "yyyy-MM-dd" };
        Option<double> scale = new("--scale") { Description = "how many items, 1 being some 4,000 in use", DefaultValueFactory = _ => 1, HelpName = "x" };
        Option<int> seed = new("--seed") { Description = "another seed, another business; the same seed, the same", DefaultValueFactory = _ => MockSettings.Default.Seed, HelpName = "n" };
        Option<bool> only = new("--data-only") { Description = "only the database and the settings: no import, no run" };
        Command command = new("mock", "Makes a test environment: the database of an invented spare-parts business, imported into a lake of its own and planned.") { folder, asOf, scale, seed, only };
        command.SetAction(parsed =>
        {
            string root = parsed.GetRequiredValue(folder).FullName;
            MockSettings settings = MockSettings.Default with { Scale = parsed.GetValue(scale), Seed = parsed.GetValue(seed) };
            if (parsed.GetValue(asOf) is string given)
            {
                if (!DateOnly.TryParseExact(given, "yyyy-MM-dd", out DateOnly day) || day < settings.From.AddDays(60)) return Refuse($"--as-of: '{given}' is not a date written yyyy-MM-dd, two months after {settings.From:yyyy-MM-dd} at least.");
                settings = settings with { AsOf = day };
            }
            if (settings.Scale is not (> 0 and <= 20)) return Refuse("--scale is above 0 and at most 20.");
            if (File.Exists(Path.Combine(root, MockDatabase.Database))) return Refuse($"{root} has an environment already: delete it, or name another folder.");

            Cli.Title("qms mock", root);
            Mocked made = Cli.Spin("Two years of business…", () => MockDatabase.Write(root, settings));
            Table shown = Cli.Table(null, "Table", "Rows");
            foreach (var (table, rows) in made.Tables) shown.AddRow(table, $"{rows:N0}");
            AnsiConsole.Write(shown);
            if (parsed.GetValue(only)) return 0;

            Command qms = parsed.RootCommandResult.Command;
            int done = qms.Parse(["lake", "import", made.Database, "--config", made.Settings]).Invoke();
            if (done == 0) done = qms.Parse(["run", $"{settings.AsOf:yyyy-MM-dd}", "--config", made.Settings]).Invoke();
            if (done == 0) Desk(Path.Combine(root, "overrides.db"), new PlanLake(Path.Combine(root, "lake")));
            if (done == 0) AnsiConsole.MarkupLine($"[green]✔[/] Planned as of {settings.AsOf:yyyy-MM-dd}. Every command takes it with [cyan]--config {Markup.Escape(made.Settings)}[/].");
            return done;
        });
        return command;
    }

    /// <summary>What planners would have set up: which code is the floor, and who may approve a flight.</summary>
    private static void Desk(string overrides, PlanLake lake)
    {
        foreach (string warehouse in MockDatabase.Mapped) new BinCodes(overrides).Mark(warehouse, [MockDatabase.FloorCode], BinCodes.Floor, "mock");
        DecisionStore decisions = new(overrides);
        FlightApprovals approvals = new(new Worklist(lake, decisions), decisions);
        approvals.Save("team.lead@example.com", "Robin Example", "Supply team lead", 500_000);
        approvals.Save("director@example.com", "Sam Example", "Director", 5_000_000);
    }

    private static int Refuse(string why)
    {
        AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(why)}");
        return 1;
    }
}
