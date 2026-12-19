using QMS.Core.Runs;

namespace QMS.Cli;

/// <summary>What a run warns of in the planners' file: overrides about to end, changes the ERP has not taken yet.</summary>
internal static class Warnings
{
    /// <summary>Warns of the production overrides valid on <paramref name="asOf"/> that end within a week: the statistics take over then.</summary>
    public static void Ending(QmsConfig config, DateOnly asOf)
    {
        if (config.OverridesPath is not string path || !File.Exists(path)) return;
        QMS.Core.Scenarios.ProductionOverrides kept = new(path);
        foreach (QMS.Core.Scenarios.ProductionPriority p in kept.Priorities().Where(p => p.ValidOn(asOf) && p.EndedOn == null && p.Until <= asOf.AddDays(QMS.Core.Scenarios.ProductionOverrides.WarnDays)))
            Spectre.Console.AnsiConsole.MarkupLine(
                $"[yellow]Route priority {p.Id} ({p.Priority.Priority} of {Spectre.Console.Markup.Escape(string.Join(" ", new[] { p.Priority.ITEMNUM, p.Priority.Warehouse, p.Priority.VendorCode, p.Priority.TransportMode }.Select(k => k ?? "*")))}, scenario {Spectre.Console.Markup.Escape(p.Scenario)}) ends {p.Until:yyyy-MM-dd}.[/]");
        foreach (QMS.Core.Scenarios.ProductionOverride o in kept.Ending(asOf))
            Spectre.Console.AnsiConsole.MarkupLine(
                $"[yellow]Override {o.Id} ({Spectre.Console.Markup.Escape(o.Cell.Cell)} = {Spectre.Console.Markup.Escape(o.Cell.Value)}, scenario {Spectre.Console.Markup.Escape(o.Scenario)}) ends {o.Until:yyyy-MM-dd}: the measured days take over then.[/]");
    }

    /// <summary>
    /// Warns of the change requests published scenarios left that the ERP has not taken yet: the plan runs on the ERP's
    /// master data only, so those cells are not in it. Nothing without a planners' file.
    /// </summary>
    public static void Pending(QmsConfig config)
    {
        if (config.OverridesPath is not string path || !File.Exists(path)) return;
        foreach (var (scenario, count) in new QMS.Core.Scenarios.ChangeRequests(path).PendingByScenario())
            Spectre.Console.AnsiConsole.MarkupLine(
                $"[yellow]Scenario {Spectre.Console.Markup.Escape(scenario)}: {count} master-data {(count == 1 ? "change" : "changes")} not yet in the ERP: this plan does not have {(count == 1 ? "it" : "them")} (qms request list).[/]");
    }
}
