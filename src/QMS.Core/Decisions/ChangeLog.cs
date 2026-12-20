using Microsoft.Data.Sqlite;

namespace QMS.Core.Decisions;

/// <summary>A change of what planning is set up with: what was changed, by whom and when.</summary>
public sealed record ChangeEntry(string What, string By, DateTime At);

/// <summary>What was changed in the lists of the planners' file that keep no history of their own; append-only, written with the change itself.</summary>
internal static class ChangeLog
{
    public const string Causes = "cause", Priorities = "route_priority", Limits = "data_limit";

    /// <summary>The thirty-third migration: the changes, and the lines of each export to the buyers as they were told, to hand out again.</summary>
    public const string Schema = """
        CREATE TABLE change_event (
            id INTEGER PRIMARY KEY,
            area TEXT NOT NULL CHECK (area <> ''),
            what TEXT NOT NULL CHECK (what <> ''),
            done_by TEXT NOT NULL CHECK (done_by <> ''),
            done_at TEXT NOT NULL
        ) STRICT;
        CREATE INDEX change_event_area ON change_event (area, id);
        CREATE TRIGGER change_event_no_update BEFORE UPDATE ON change_event BEGIN SELECT RAISE(ABORT, 'change_event is append-only'); END;
        CREATE TRIGGER change_event_no_delete BEFORE DELETE ON change_event BEGIN SELECT RAISE(ABORT, 'change_event is append-only'); END;
        CREATE TABLE order_export_content (
            export_id INTEGER PRIMARY KEY REFERENCES order_export (id),
            lines TEXT NOT NULL CHECK (json_valid(lines))
        ) STRICT;
        CREATE TRIGGER order_export_content_no_update BEFORE UPDATE ON order_export_content BEGIN SELECT RAISE(ABORT, 'order_export_content is append-only'); END;
        CREATE TRIGGER order_export_content_no_delete BEFORE DELETE ON order_export_content BEGIN SELECT RAISE(ABORT, 'order_export_content is append-only'); END;
        """;

    public static void Note(SqliteConnection connection, string area, string what, string by) =>
        connection.Run("INSERT INTO change_event (area, what, done_by, done_at) VALUES ($area, $what, $by, $at)", ("$area", area), ("$what", what), ("$by", by), ("$at", PlannersSql.Now()));

    /// <summary>The changes of an area, the newest first.</summary>
    public static List<ChangeEntry> Of(OverridesFile file, string area)
    {
        using SqliteConnection connection = file.Open();
        using SqliteCommand command = connection.Command("SELECT what, done_by, done_at FROM change_event WHERE area = $area ORDER BY id DESC", ("$area", area));
        return command.Rows(r => new ChangeEntry(r.GetString(0), r.GetString(1), PlannersSql.Time(r.GetString(2))));
    }
}
