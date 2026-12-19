using System.CommandLine;
using Polars.CSharp;
using QMS.Core.Scenarios;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>
/// `qms request`: the change requests published scenarios left for the ERP ([overrides] file): listed, exported for the
/// mass update (CSV, JSON or Excel), withdrawn. `qms lake import` settles them against what the ERP holds.
/// </summary>
internal static class RequestCommands
{
    public static Command Request() => new("request", "Change requests for the ERP, from published scenarios: list, export for the mass update, withdraw.")
    {
        List(), Export(), Withdraw(),
    };

    private static Option<string?> StateOption() => new("--state")
    {
        Description = $"only those {ChangeRequests.Pending}, {ChangeRequests.Applied}, {ChangeRequests.Superseded} or {ChangeRequests.Withdrawn}",
        HelpName = "state",
    };

    private static Command List()
    {
        Option<bool> all = new("--all") { Description = "every request, not only the pending" };
        Option<string?> state = StateOption();
        Option<FileInfo?> config = Cli.Config();
        Command command = new("list", "The change requests, oldest first: the pending, or all.") { all, state, config };
        command.SetAction(parsed =>
        {
            ChangeRequests requests = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(config))));
            Cli.Title("qms request list");
            List<ChangeRequest> shown = requests.List(state: parsed.GetValue(state) ?? (parsed.GetValue(all) ? null : ChangeRequests.Pending));
            if (shown.Count == 0)
            {
                Cli.Note("No change requests: a published scenario leaves them (qms scenario publish).");
                return 0;
            }
            Table table = Cli.Table(null, "Id", "Scenario", "Cell", "Before", "Requested", "State", "Found", "Raised");
            table.Columns[2].LeftAligned();
            foreach (ChangeRequest r in shown)
                table.AddRow($"{r.Id}", Markup.Escape(r.Scenario), Markup.Escape(r.Cell.Cell), Markup.Escape(r.Before ?? "-"), Markup.Escape(r.Requested), State(r.State),
                    Markup.Escape(r.Found ?? ""), $"{r.RaisedAt.ToLocalTime():yyyy-MM-dd}");
            AnsiConsole.Write(table);
            return 0;
        });
        return command;
    }

    private static Command Export()
    {
        Argument<FileInfo> to = new("file") { Description = "where to write: .csv, .json or .xlsx", HelpName = "requests.xlsx" };
        Option<string?> format = new("--format") { Description = "csv, json or xlsx; else by the file's extension", HelpName = "format" };
        format.AcceptOnlyFromAmong("csv", "json", "xlsx");
        Option<bool> all = new("--all") { Description = "every request, not only the pending" };
        Option<string?> state = StateOption();
        Option<FileInfo?> config = Cli.Config();
        Command command = new("export", "Writes the change requests for the ERP's mass update: the pending by default, a row each with the cell's key, its value before and the one requested.")
        {
            to, format, all, state, config,
        };
        command.SetAction(parsed =>
        {
            ChangeRequests requests = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(config))));
            FileInfo file = parsed.GetRequiredValue(to);
            string kind = parsed.GetValue(format) ?? file.Extension.TrimStart('.').ToLowerInvariant();
            Cli.Title("qms request export", file.FullName);
            List<ChangeRequest> chosen = requests.List(state: parsed.GetValue(state) ?? (parsed.GetValue(all) ? null : ChangeRequests.Pending));
            using DataFrame rows = ChangeRequests.Frame(chosen);
            switch (kind)
            {
                case "csv": rows.WriteCsv(file.FullName); break;
                case "json": rows.WriteJson(file.FullName); break;
                case "xlsx": rows.WriteExcel(file.FullName, sheetName: "change requests", autofit: true, freezeHeader: true); break;
                default:
                    AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(file.Name)}: give --format csv, json or xlsx, or a file of one of those extensions.");
                    return 1;
            }
            AnsiConsole.MarkupLine($"[green]✔[/] {chosen.Count} change requests written as {kind} to {Markup.Escape(file.FullName)}.");
            return 0;
        });
        return command;
    }

    private static Command Withdraw()
    {
        Argument<long> id = new("id") { Description = "the request (qms request list)" };
        Option<string> note = new("--note") { Description = "why it is not to reach the ERP", Required = true };
        Option<FileInfo?> config = Cli.Config();
        Command command = new("withdraw", "Withdraws a pending change request, saying why: the scenario's value is not to reach the ERP after all.") { id, note, config };
        command.SetAction(parsed =>
        {
            ChangeRequests requests = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(config))));
            Cli.Title("qms request withdraw");
            try
            {
                requests.Withdraw(parsed.GetValue(id), Environment.UserName, parsed.GetRequiredValue(note));
                AnsiConsole.MarkupLine($"[green]✔[/] Change request {parsed.GetValue(id)} withdrawn.");
                return 0;
            }
            catch (InvalidOperationException e)
            {
                AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(e.Message)}");
                return 1;
            }
        });
        return command;
    }

    private static string State(string state) => state switch
    {
        ChangeRequests.Pending => "[yellow]pending[/]",
        ChangeRequests.Applied => "[green]applied[/]",
        ChangeRequests.Superseded => "[blue]superseded[/]",
        _ => "[grey]withdrawn[/]",
    };
}
