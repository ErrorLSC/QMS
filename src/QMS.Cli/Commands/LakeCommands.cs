using QMS.Core.Runs;
using System.CommandLine;
using Polars.CSharp;
using QMS.Core.Storage;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>`qms lake`: the plans kept in the lake ([lake] in the settings), their drafts published or discarded, the tables kept lean.</summary>
internal static class LakeCommands
{

    public static Command Lake() => new("lake", "The lake ([lake] in the settings): the warehouse imported, the history of the plans, the draft against what is published, publish, discard, upkeep.")
    {
        Import(), Migrate(), History(), Diff(), Publish(), Discard(), Maintain(),
    };

    /// <summary>A command on the settings' lake: none without [lake] is an error, as is a table the lake does not have yet.</summary>
    private static Command On(
        string name, string description, Argument[] arguments, Option[] options, Func<ParseResult, PlanLake, IEnumerable<(string Table, IReadOnlyList<string> Key)>, int> work,
        bool empty = false, Func<ParseResult, QmsConfig, bool>? stopped = null, string? writes = null, Func<ParseResult, string>? subject = null) =>
        With(name, description, arguments, options, (parsed, file, lake, tables) =>
            writes == null ? work(parsed, lake, tables) : LakeTurn.Take(file, writes, subject?.Invoke(parsed) ?? name, _ => work(parsed, lake, tables)), empty, stopped);

    /// <summary>The same, for a command that needs the settings too.</summary>
    private static Command With(
        string name, string description, Argument[] arguments, Option[] options, Func<ParseResult, QmsConfig, PlanLake, IEnumerable<(string Table, IReadOnlyList<string> Key)>, int> work,
        bool empty = false, Func<ParseResult, QmsConfig, bool>? stopped = null)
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
            // The logs too, without a key: they are published and discarded with the tables, never compared.
            (string, IReadOnlyList<string>)[] tables =
                [.. PlanTables.All.Select(t => (t.Name, t.Key)).Concat(PlanTables.Logs.Select(l => (l, (IReadOnlyList<string>)[]))).Where(t => lake.Has(t.Item1))];
            if (tables.Length == 0 && !empty)
            {
                AnsiConsole.MarkupLine("[yellow]The lake has no plans yet: mrp and consolidate write them.[/]");
                return 0;
            }
            if (stopped?.Invoke(parsed, file) == true) return 1;
            return work(parsed, file, lake, tables);
        });
        return command;
    }

    private static Command Import()
    {
        Argument<FileInfo?> source = new("source") { Description = "the warehouse's SQLite database, opened read-only; else the settings' [warehouse] path", HelpName = "WHMaster.db", Arity = ArgumentArity.ZeroOrOne };
        return With("import", "Imports the warehouse into the lake: its raw tables in place of what they held, the chain's own only where the lake has none; every cell compared.", [source], [],
            (parsed, file, lake, _) =>
            {
                string? from = parsed.GetValue(source)?.FullName ?? file.WarehousePath;
                if (from == null || !File.Exists(from))
                {
                    AnsiConsole.MarkupLine(from == null ? "[red]✖[/] No database: name it, or set [[warehouse]] path in the settings." : $"[red]✖[/] {Markup.Escape(from)} is not there.");
                    return 1;
                }
                ImportDone done = LakeTurn.Take(file, LakeJobs.Import, Path.GetFileName(from), job =>
                {
                    ImportDone imported = Cli.Spin("Importing and comparing every cell…", () => WarehouseImport.Run(lake, from, file.OverridesPath, Environment.UserName, job.Step));
                    job.End(null, imported.Said);
                    return imported;
                });
                Table shown = Cli.Table(null, "Table", "Rows", "Columns", "");
                foreach (LakeImported t in done.Tables)
                    shown.AddRow(t.Name, t.Done == LakeImport.Kept ? "[grey]-[/]" : $"{t.Rows:N0}", $"{t.Columns}",
                        t.Done switch
                        {
                            LakeImport.Kept => "[grey]kept: the chain's[/]",
                            LakeImport.Retired => "[grey]left out: the chain replaced it[/]",
                            LakeImport.Seeded => "[cyan]seeded[/]",
                            _ => "[green]imported[/]",
                        });
                AnsiConsole.Write(shown);
                AnsiConsole.MarkupLine($"[green]✔[/] {done.Written} tables written; every cell compared with the source.");
                if (done.Applied + done.Superseded > 0)
                    AnsiConsole.MarkupLine($"[green]✔[/] Change requests: {done.Applied} applied in the ERP, {done.Superseded} superseded by another value (qms request list --all).");
                Warnings.Pending(file);
                return 0;
            }, empty: true);
    }

    private static Command Migrate() => On("migrate", "Brings a lake an earlier QMS wrote to this one's tables, in place where Iceberg allows; again, it does nothing.", [], [],
        (_, lake, _) =>
        {
            IReadOnlyList<LakeMigrated> done = Cli.Spin("Migrating…", () => LakeMigration.Run(lake));
            if (done.Count == 0)
            {
                AnsiConsole.MarkupLine("[green]✔[/] The lake is up to date: nothing to migrate.");
                return 0;
            }
            Table shown = Cli.Table(null, "Table", "Done");
            foreach (LakeMigrated m in done) shown.AddRow(m.Table.ToLowerInvariant(), Markup.Escape(m.Done));
            AnsiConsole.Write(shown);
            return 0;
        }, empty: true, writes: LakeJobs.Upkeep);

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
            foreach (var (table, key) in tables.Where(t => t.Key.Count > 0))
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
        return With("publish", "Publishes the draft: what is published moves forward to it, and the day is tagged. Not one whose order history is in doubt, unless it was approved (qms release).", [asOf], [], (parsed, file, lake, tables) =>
            LakeTurn.Take(file, LakeJobs.Publish, $"{parsed.GetValue(asOf):yyyy-MM-dd}", _ =>
            {
                DateOnly day = parsed.GetValue(asOf);
                foreach (var (table, _) in tables)
                    AnsiConsole.MarkupLine(lake.Publish(table, day)
                        ? $"[green]✔[/] {table.ToLowerInvariant()} published, tagged {PlanLake.Tag(day)}"
                        : $"[grey]· {table.ToLowerInvariant()}: nothing in the draft to publish[/]");
                Floors(file, day);
                return 0;
            }), stopped: (parsed, file) => ReleaseCommands.Held(Stores.Open(file, parsed.GetValue(asOf)), file));
    }

    private static Command Discard() => On("discard", "Discards the draft: it goes back to what is published.", [], [], (_, lake, tables) =>
    {
        foreach (var (table, _) in tables)
            AnsiConsole.MarkupLine(lake.Discard(table)
                ? $"[green]✔[/] {table.ToLowerInvariant()}: draft discarded"
                : $"[grey]· {table.ToLowerInvariant()}: nothing in the draft to discard[/]");
        return 0;
    }, writes: LakeJobs.Discard, subject: _ => "");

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
        }, writes: LakeJobs.Upkeep);
    }

    /// <summary>After a plan is published: the safety stock floors over by its day, which the ERP is asked to clear.</summary>
    internal static void Floors(QmsConfig? file, DateOnly day)
    {
        if (file?.OverridesPath is not string path || !File.Exists(path)) return;
        int cleared = new QMS.Core.Scenarios.ChangeRequests(path).ClearEndedFloors(day, Environment.UserName);
        if (cleared > 0) Cli.Note($"{cleared} safety stock floors ended: the ERP is asked to clear them (qms request list).");
    }
}
