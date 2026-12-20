using Microsoft.Data.Sqlite;

namespace QMS.Core.Decisions;

/// <summary>
/// What was settled with the vendor of a PO line not shipped yet: it sails in the week of <paramref name="ShipWeekStart"/>
/// (a Monday), or is held, no sailing counting on it (null).
/// </summary>
public sealed record LoadingAgreement(string PONUM, string POLINE, DateOnly? ShipWeekStart, string SetBy, DateTime SetAt);

/// <summary>
/// The loadings settled with the vendors, in the planners' file: the consolidation plans the other cargo around them
/// (<see cref="Fcl.ConsolidationSettings.Agreed"/>). One whose week has passed with the line not shipped counts no more.
/// </summary>
/// <remarks>Append-only: a line's last word holds, and one released is the plan's to place again.</remarks>
public sealed class LoadingAgreements(string path)
{
    /// <summary>The fifteenth migration.</summary>
    public const string Schema = """
        CREATE TABLE loading_agreement (
            id INTEGER PRIMARY KEY,
            PONUM TEXT NOT NULL CHECK (PONUM <> ''), POLINE TEXT NOT NULL CHECK (POLINE <> ''),
            state TEXT NOT NULL CHECK (state IN ('agreed', 'held', 'released')),
            ship_week_start TEXT CHECK (ship_week_start GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]' AND strftime('%w', ship_week_start) = '1'),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL,
            CHECK ((state = 'agreed') = (ship_week_start IS NOT NULL))
        ) STRICT;
        CREATE INDEX loading_agreement_line ON loading_agreement (PONUM, POLINE, id);
        CREATE TRIGGER loading_agreement_no_update BEFORE UPDATE ON loading_agreement BEGIN SELECT RAISE(ABORT, 'loading_agreement is append-only'); END;
        CREATE TRIGGER loading_agreement_no_delete BEFORE DELETE ON loading_agreement BEGIN SELECT RAISE(ABORT, 'loading_agreement is append-only'); END;
        """;

    private readonly OverridesFile _file = new(path);

    /// <summary>What holds now, by PO line.</summary>
    public List<LoadingAgreement> Now()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("""
            SELECT PONUM, POLINE, ship_week_start, set_by, set_at FROM loading_agreement a
            WHERE state <> 'released' AND id = (SELECT max(id) FROM loading_agreement b WHERE b.PONUM = a.PONUM AND b.POLINE = a.POLINE)
            ORDER BY PONUM, POLINE
            """);
        return command.Rows(r => new LoadingAgreement(r.GetString(0), r.GetString(1), r.IsDBNull(2) ? null : PlannersSql.Date(r.GetString(2)), r.GetString(3),
                PlannersSql.Time(r.GetString(4))));
    }

    /// <summary>Records what was settled of the lines, all or none: the Monday of the week each sails in, or null to hold it.</summary>
    public void Settle(IEnumerable<(string PONUM, string POLINE, DateOnly? Week)> lines, string by) =>
        Insert(lines.Select(l => (l.PONUM, l.POLINE, l.Week == null ? "held" : "agreed", l.Week)), by);

    /// <summary>Leaves the lines to the plan again.</summary>
    public void Release(IEnumerable<(string PONUM, string POLINE)> lines, string by) => Insert(lines.Select(l => (l.PONUM, l.POLINE, "released", (DateOnly?)null)), by);

    private void Insert(IEnumerable<(string PONUM, string POLINE, string State, DateOnly? Week)> rows, string by)
    {
        string at = PlannersSql.Now();
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        foreach (var (po, line, state, week) in rows)
        {
            connection.Run("INSERT INTO loading_agreement (PONUM, POLINE, state, ship_week_start, set_by, set_at) VALUES ($po, $line, $state, $week, $by, $at)",
                ("$po", po), ("$line", line), ("$state", state), ("$week", week is DateOnly monday ? PlannersSql.Text(monday) : null), ("$by", by), ("$at", at));
        }
        transaction.Commit();
    }
}
