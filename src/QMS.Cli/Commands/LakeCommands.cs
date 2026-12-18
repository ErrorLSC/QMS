using System.CommandLine;
using Polars.CSharp;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Storage;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>`qms lake`: the plans kept in the lake ([lake] in the settings), their drafts published or discarded, the tables kept lean.</summary>
internal static class LakeCommands
{
    /// <summary>The tables the chain keeps in the lake, with the columns that identify a line.</summary>
    private static readonly (string Table, string[] Key)[] Tables = [(MrpTable.Name, MrpTable.Key), (Consolidation.Name, ConsolidationTable.Key)];

    public static Command Lake() => new("lake", "The plans kept in the lake ([lake] in the settings): history, the draft against what is published, publish, discard, upkeep.")
    {
        History(), Diff(), Publish(), Discard(), Maintain(),
    };

    /// <summary>A command on the settings' lake: none without [lake] is an error, as is a table the lake does not have yet.</summary>
    private static Command On(string name, string description, Argument[] arguments, Option[] options, Func<ParseResult, PlanLake, IEnumerable<(string Table, string[] Key)>, int> work)
    {
        Option<FileInfo?> config = Cli.Config();
        Command command = new(name, description);
        foreach (Argument a in arguments) command.Arguments.Add(a);
        foreach (Option o in options) command.Options.Add(o);
        command.Options.Add(config);
        command.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            if (file.PlanLake is not PlanLake lake)
            {
                AnsiConsole.MarkupLine($"[red]No lake: {(file.Source == null ? "no settings file" : Markup.Escape(file.Source) + " has no [[lake]] path")}.[/]");
                return 1;
            }
            Cli.Title($"qms lake {name}", $"{lake.Root}{(lake.Review ? ", plans reviewed" : "")}");
            (string, string[])[] tables = [.. Tables.Where(t => lake.Has(t.Table))];
            if (tables.Length == 0)
            {
                AnsiConsole.MarkupLine("[yellow]The lake has no plans yet: mrp and consolidate write them.[/]");
                return 0;
            }
            return work(parsed, lake, tables);
        });
        return command;
    }

    private static Command History() => On("history", "Each table's snapshots, branches and tagged days.", [], [], (_, lake, tables) =>
    {
        foreach (var (table, _) in tables)
        {
            IcebergTableDetail detail = Iceberg.Detail(lake.Location(table));
            using DataFrame refs = Iceberg.Refs(lake.Location(table));
            using DataFrame snapshots = Iceberg.Snapshots(lake.Location(table));
            Table shown = Cli.Table(
                $"{table.ToLowerInvariant()}: {detail.NumRecords:N0} rows in {detail.NumFiles:N0} files, {detail.SnapshotCount} snapshots", "Ref", "Kind", "Snapshot", "Committed");
            Dictionary<long, DateTimeOffset> committed = [];
            for (int i = 0; i < snapshots.Height; i++) committed[snapshots.GetValue<long>(i, "snapshot_id")] = snapshots.GetValue<DateTimeOffset>(i, "committed_at");
            for (int i = 0; i < refs.Height; i++)
            {
                long id = refs.GetValue<long>(i, "snapshot_id");
                string kind = refs.GetValue<string>(i, "type") ?? "", name = refs.GetValue<string>(i, "name") ?? "";
                shown.AddRow(
                    kind == "BRANCH" ? $"[cyan]{Markup.Escape(name)}[/]" : Markup.Escape(name),
                    kind.ToLowerInvariant(), $"{id}", committed.TryGetValue(id, out DateTimeOffset at) ? $"{at.ToLocalTime():yyyy-MM-dd HH:mm:ss}" : "[grey]-[/]");
            }
            AnsiConsole.Write(shown);
        }
        return 0;
    });

    private static Command Diff()
    {
        Argument<DateOnly> asOf = Cli.Date("as-of", "the day planned as of");
        Option<int> show = new("--lines") { Description = "lines shown of each kind (new, changed, gone)", DefaultValueFactory = _ => 10, HelpName = "n" };
        return On("diff", "A day's plan in the draft against what is published: lines new, changed and gone.", [asOf], [show], (parsed, lake, tables) =>
        {
            DateOnly day = parsed.GetValue(asOf);
            int most = parsed.GetValue(show);
            Table summary = Cli.Table(null, "Table", "Published", "Draft", "New", "Changed", "Gone");
            List<(string Table, string Kind, string Line)> lines = [];
            foreach (var (table, key) in tables)
            {
                using LakeDiff diff = lake.Diff(table, day, key);
                summary.AddRow(
                    table.ToLowerInvariant(), $"{diff.Published:N0}", $"{diff.Drafted:N0}", Count(diff.New.Height, "green"), Count(diff.Changed.Height, "yellow"),
                    Count(diff.Removed.Height, "red"));
                foreach (var (kind, frame) in new[] { ("[green]new[/]", diff.New), ("[yellow]changed[/]", diff.Changed), ("[red]gone[/]", diff.Removed) })
                    for (int i = 0; i < Math.Min(frame.Height, most); i++)
                        lines.Add((table.ToLowerInvariant(), kind, string.Join("  ", key.Select(k => $"{frame[k][i]}"))));
            }
            AnsiConsole.Write(summary);
            if (lake.Review == false) Cli.Note("Plans are published as they are written ([lake] review is off): the draft is what is published.");
            if (lines.Count > 0)
            {
                Table shown = Cli.Table($"Lines (the first {most} of each kind)", "Table", "", "Line");
                shown.Columns[^1].LeftAligned();
                foreach (var (table, kind, line) in lines) shown.AddRow(table, kind, Markup.Escape(line));
                AnsiConsole.Write(shown);
            }
            return 0;
        });

        static string Count(long n, string colour) => n == 0 ? "[grey]0[/]" : $"[{colour}]{n:N0}[/]";
    }

    private static Command Publish()
    {
        Argument<DateOnly> asOf = Cli.Date("as-of", "the day planned as of: the tag the published plan gets");
        return On("publish", "Publishes the draft: what is published moves forward to it, and the day is tagged.", [asOf], [], (parsed, lake, tables) =>
        {
            DateOnly day = parsed.GetValue(asOf);
            foreach (var (table, _) in tables)
                AnsiConsole.MarkupLine(lake.Publish(table, day)
                    ? $"[green]✔[/] {table.ToLowerInvariant()} published, tagged {PlanLake.Tag(day)}"
                    : $"[grey]· {table.ToLowerInvariant()}: nothing in the draft to publish[/]");
            return 0;
        });
    }

    private static Command Discard() => On("discard", "Discards the draft: it goes back to what is published.", [], [], (_, lake, tables) =>
    {
        foreach (var (table, _) in tables)
            AnsiConsole.MarkupLine(lake.Discard(table)
                ? $"[green]✔[/] {table.ToLowerInvariant()}: draft discarded"
                : $"[grey]· {table.ToLowerInvariant()}: nothing in the draft to discard[/]");
        return 0;
    });

    private static Command Maintain()
    {
        Option<int> keep = new("--keep-days") { Description = "days of snapshots kept (each branch's newest and the tagged days always)", DefaultValueFactory = _ => 30, HelpName = "days" };
        return On("maintain", "Keeps the tables lean: old snapshots expire, small files and manifests are compacted, files nothing reaches deleted.", [], [keep], (parsed, lake, tables) =>
        {
            TimeSpan days = TimeSpan.FromDays(parsed.GetValue(keep));
            Table shown = Cli.Table(null, "Table", "Snapshots", "Data files", "Orphans deleted");
            foreach (var (table, _) in tables)
            {
                LakeUpkeep u = Cli.Spin($"{table.ToLowerInvariant()}…", () => lake.Maintain(table, days));
                shown.AddRow(table.ToLowerInvariant(), $"{u.SnapshotsBefore} → {u.SnapshotsAfter}", $"{u.FilesBefore} → {u.FilesAfter}", $"{u.Orphans}");
            }
            AnsiConsole.Write(shown);
            return 0;
        });
    }
}
