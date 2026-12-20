using QMS.Core.Runs;
using System.CommandLine;
using QMS.Core.Scenarios;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>
/// `qms override`: the production overrides published scenarios left ([overrides] file): values that come before what is
/// measured for a while (a mode's transport days, a vendor's prepare days), each with its validity; listed, or ended early.
/// </summary>
internal static class OverrideCommands
{
    public static Command Override() => new("override", "Production overrides from published scenarios: values before the measured, for a while; list, end early.")
    {
        List(), End(),
    };

    private static Command List()
    {
        Option<DateOnly?> on = new("--on") { Description = "only those a run as of this day takes", HelpName = "yyyy-mm-dd" };
        Option<FileInfo?> config = Cli.Config();
        Command command = new("list", "The production overrides, newest first: what, from which scenario, valid when, ended or not.") { on, config };
        command.SetAction(parsed =>
        {
            ProductionOverrides kept = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(config))));
            Cli.Title("qms override list");
            DateOnly? day = parsed.GetValue(on);
            List<ProductionOverride> shown = [.. kept.List().Where(o => day is not DateOnly d || o.ValidOn(d))];
            List<ProductionPriority> ranked = [.. kept.Priorities().Where(p => day is not DateOnly d || p.ValidOn(d))];
            List<ProductionForecast> foreseen = [.. kept.Forecasts().Where(f => day is not DateOnly d || f.ValidOn(d))];
            if (shown.Count == 0 && ranked.Count == 0 && foreseen.Count == 0)
            {
                Cli.Note("No production overrides: a published scenario leaves them for its transport days, prepare days, route priorities and forecasts (qms scenario publish).");
                return 0;
            }
            if (ranked.Count > 0)
            {
                Table priorities = Cli.Table("Route priorities (end with --priority)", "Id", "Scenario", "Priority", "Routes", "Valid", "Ended");
                foreach (ProductionPriority p in ranked)
                    priorities.AddRow($"{p.Id}", Markup.Escape(p.Scenario), $"{p.Priority.Priority}",
                        Markup.Escape(string.Join(" ", new[] { p.Priority.ITEMNUM, p.Priority.Warehouse, p.Priority.VendorCode, p.Priority.TransportMode }.Select(k => k ?? "*"))),
                        $"{p.From:yyyy-MM-dd} to {p.Until:yyyy-MM-dd}", p.EndedOn is DateOnly ended ? $"{ended:yyyy-MM-dd} {Markup.Escape(p.EndNote ?? "")}" : "[grey]-[/]");
                AnsiConsole.Write(priorities);
            }
            if (foreseen.Count > 0)
            {
                Table forecasts = Cli.Table("Forecasts in place of the statistical (end with --forecast)", "Id", "Scenario", "Item", "Warehouse", "Months", "A month", "Why", "Ended");
                foreach (ProductionForecast f in foreseen)
                    forecasts.AddRow($"{f.Id}", Markup.Escape(f.Scenario), Markup.Escape(f.Forecast.ITEMNUM), Markup.Escape(f.Forecast.Warehouse), $"{f.Forecast.From:yyyy-MM} to {f.Forecast.To:yyyy-MM}",
                        $"{f.Forecast.Quantity:N0}", Markup.Escape(f.Note), f.EndedOn is DateOnly ended ? $"{ended:yyyy-MM-dd} {Markup.Escape(f.EndNote ?? "")}" : "[grey]-[/]");
                AnsiConsole.Write(forecasts);
            }
            if (shown.Count == 0) return 0;
            Table table = Cli.Table(null, "Id", "Scenario", "Cell", "Value", "Valid", "Ended");
            table.Columns[2].LeftAligned();
            foreach (ProductionOverride o in shown)
                table.AddRow($"{o.Id}", Markup.Escape(o.Scenario), Markup.Escape(o.Cell.Cell), Markup.Escape(o.Cell.Value), $"{o.From:yyyy-MM-dd} to {o.Until:yyyy-MM-dd}",
                    o.EndedOn is DateOnly ended ? $"{ended:yyyy-MM-dd} {Markup.Escape(o.EndNote ?? "")}" : "[grey]-[/]");
            AnsiConsole.Write(table);
            return 0;
        });
        return command;
    }

    private static Command End()
    {
        Argument<long> id = new("id") { Description = "the override (qms override list)" };
        Argument<DateOnly> on = Cli.Date("on", "the first as-of day that no longer takes it");
        Option<string?> note = new("--note") { Description = "why it ends early, by this or by --reason" };
        Option<string?> reason = new("--reason") { Description = "why, chosen from the list (qms reason list --for end)", HelpName = "code" };
        Option<bool> priority = new("--priority") { Description = "the id is a route priority's, not a transport or prepare override's" };
        Option<bool> forecast = new("--forecast") { Description = "the id is a forecast's" };
        Option<FileInfo?> config = Cli.Config();
        Command command = new("end", "Ends a production override early, saying why: runs as of that day and after take the measured days (or the priorities as before) again.")
        {
            id, on, reason, note, priority, forecast, config,
        };
        command.SetAction(parsed =>
        {
            ProductionOverrides kept = new(Stores.Overrides(QmsConfig.Find(parsed.GetValue(config))));
            Cli.Title("qms override end");
            try
            {
                if (parsed.GetValue(priority))
                    kept.EndPriority(parsed.GetValue(id), parsed.GetValue(on), Environment.UserName,
                        new InputReasons(Stores.Overrides(QmsConfig.Find(parsed.GetValue(config)))).Say(InputReasons.End, parsed.GetValue(reason), parsed.GetValue(note)) ?? "");
                else if (parsed.GetValue(forecast)) kept.EndForecast(parsed.GetValue(id), parsed.GetValue(on), Environment.UserName, parsed.GetValue(note), parsed.GetValue(reason));
                else kept.End(parsed.GetValue(id), parsed.GetValue(on), Environment.UserName, parsed.GetValue(note), parsed.GetValue(reason));
                AnsiConsole.MarkupLine($"[green]✔[/] Override {parsed.GetValue(id)} ends {parsed.GetValue(on):yyyy-MM-dd}.");
                return 0;
            }
            catch (Exception e) when (e is InvalidOperationException or ArgumentException)
            {
                AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(e.Message)}");
                return 1;
            }
        });
        return command;
    }
}
