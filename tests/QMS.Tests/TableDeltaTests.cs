using Polars.CSharp;
using QMS.Core.Changes;
using QMS.Core.Storage;
using Pl = Polars.CSharp.Polars;

namespace QMS.Tests;

public sealed class TableDeltaTests
{
    private static readonly DateOnly Today = new(2025, 7, 18);
    private static readonly DateTime Now = new(2025, 7, 18, 14, 30, 5, 123, 456);
    private static readonly DeltaRules Rules = new(["Item", "Site"], Monitored: ["Kind", "Days"], Excluded: ["CalcDate"]);

    private sealed record Line(string? Item, string? Site, string? Kind, long? Days, double? Ratio, DateOnly? CalcDate);

    private static Line Plain(string item) => new(item, "S1", "Steady", 37, 0.5, Today);

    private static DataFrame Frame(params Line[] lines) => DataFrame.FromColumns(
        new Series("Item", lines.Select(l => l.Item).ToArray()),
        new Series("Site", lines.Select(l => l.Site).ToArray()),
        new Series("Kind", lines.Select(l => l.Kind).ToArray()),
        new Series("Days", lines.Select(l => l.Days).ToArray()),
        new Series("Ratio", lines.Select(l => l.Ratio).ToArray()),
        new Series("CalcDate", lines.Select(l => l.CalcDate).ToArray()));

    private static TableDelta Compare(Line[] existing, Line[] incoming, DeltaRules? rules = null)
    {
        using DataFrame was = Frame(existing), now = Frame(incoming);
        return TableDelta.Between(was, now, rules ?? Rules, Now, "Test");
    }

    private static object?[][] Rows(DataFrame frame) =>
        [.. Enumerable.Range(0, (int)frame.Height).Select(r => frame.Columns.Select(c => frame[c][r]).ToArray())];

    private static object?[] Items(DataFrame frame) => [.. Rows(frame).Select(r => r[0])];

    [Fact]
    public void Floating_values_that_agree_to_twelve_digits_are_the_same()
    {
        Line[] existing =
        [
            Plain("same") with { Ratio = 0.1 + 0.2 }, Plain("near") with { Ratio = 1e6 }, Plain("moved") with { Ratio = 1 },
            Plain("gone") with { Ratio = 2 }, Plain("flipped") with { Ratio = double.PositiveInfinity }, Plain("still") with { Ratio = double.PositiveInfinity },
        ];
        Line[] incoming =
        [
            Plain("same") with { Ratio = 0.3 }, Plain("near") with { Ratio = 1e6 * (1 + 1e-13) }, Plain("moved") with { Ratio = 1 + 1e-9 },
            Plain("gone") with { Ratio = null }, Plain("flipped") with { Ratio = double.NegativeInfinity }, Plain("still") with { Ratio = double.PositiveInfinity },
        ];

        using TableDelta delta = Compare(existing, incoming);

        Assert.Equal(["moved", "gone", "flipped"], Items(delta.Changed));
    }

    [Fact]
    public void Rows_are_new_changed_or_left_out()
    {
        Line[] existing = [Plain("a"), Plain("b"), Plain("c"), Plain("gone")];
        Line changed = Plain("c") with { Kind = "Lumpy", Days = 40, CalcDate = Today.AddDays(1) };

        using TableDelta delta = Compare(existing, [Plain("z"), changed, Plain("a"), Plain("d"), Plain("b") with { Site = "S2" }]);

        Assert.Equal(["z", "d", "b"], Items(delta.New));
        using DataFrame expected = Frame(changed);
        Assert.True(delta.Changed.Equals(expected)); // the excluded date included
        Assert.Equal(["Item", "Site", "FIELD_NAME", "OLD_VALUE", "NEW_VALUE", "CHANGE_DATE", "CHANGE_REASON"], delta.Log.Columns);
        Assert.Equal(
            [
                ["z", "S1", "Kind", null, "Steady", Now, "Test"],
                ["z", "S1", "Days", null, "37", Now, "Test"],
                ["c", "S1", "Kind", "Steady", "Lumpy", Now, "Test"],
                ["c", "S1", "Days", "37", "40", Now, "Test"], // not 37.0
                ["d", "S1", "Kind", null, "Steady", Now, "Test"],
                ["d", "S1", "Days", null, "37", Now, "Test"],
                ["b", "S2", "Kind", null, "Steady", Now, "Test"],
                ["b", "S2", "Days", null, "37", Now, "Test"],
            ],
            Rows(delta.Log));
    }

    [Fact]
    public void Null_is_a_value()
    {
        Line empty = new("", "S1", null, null, null, null);
        using TableDelta delta = Compare(
            [empty with { Item = "to" }, Plain("from"), empty with { Item = "both" }],
            [empty with { Item = "to", Kind = "New" }, Plain("from") with { Kind = null }, empty with { Item = "both" }, empty with { Item = "new" }]);

        Assert.Equal(["to", "from"], Items(delta.Changed));
        Assert.Equal(["new"], Items(delta.New)); // "both" is null throughout and still known
        Assert.Equal([["to", null, "New"], ["from", "Steady", null]], Rows(delta.Log).Select(r => new[] { r[0], r[3], r[4] }));
    }

    [Theory]
    [InlineData(double.PositiveInfinity, double.PositiveInfinity, false)]
    [InlineData(double.NaN, double.NaN, false)]
    [InlineData(double.PositiveInfinity, double.NegativeInfinity, true)]
    [InlineData(double.NaN, 1.0, true)]
    [InlineData(double.PositiveInfinity, null, true)]
    [InlineData(double.NaN, null, true)]
    [InlineData(0.1, 0.30000000000000004, true)]
    public void Special_numbers_are_compared_as_values(double? was, double? now, bool changed)
    {
        using TableDelta delta = Compare([Plain("a") with { Ratio = was }], [Plain("a") with { Ratio = now }]);

        Assert.Equal(changed ? 1 : 0, delta.Changed.Height);
        Assert.True(delta.New.IsEmpty);
        Assert.True(delta.Log.IsEmpty); // Ratio is not monitored
    }

    [Fact]
    public void Numbers_and_dates_are_logged_as_plain_text()
    {
        using TableDelta delta = Compare(
            [Plain("a") with { Ratio = 37 }],
            [Plain("a") with { Ratio = 0.1, CalcDate = new(2024, 2, 29) }],
            new(["Item", "Site"], Monitored: ["Ratio", "CalcDate"]));

        Assert.Equal([["37.0", "0.1"], ["2025-07-18", "2024-02-29"]], Rows(delta.Log).Select(r => new[] { r[3], r[4] }));
    }

    [Fact]
    public void An_excluded_column_alone_changes_nothing()
    {
        using TableDelta delta = Compare([Plain("a")], [Plain("a") with { CalcDate = null }]);

        Assert.True(delta.New.IsEmpty && delta.Changed.IsEmpty && delta.Log.IsEmpty);
    }

    [Fact]
    public void Empty_sides_keep_their_columns()
    {
        using TableDelta first = Compare([], [Plain("a")]);
        Assert.Equal(["a"], Items(first.New));
        Assert.True(first.Changed.IsEmpty && first.Log.IsEmpty); // a first load is not logged

        using TableDelta nothing = Compare([Plain("a")], []);
        Assert.True(nothing.New.IsEmpty && nothing.Changed.IsEmpty && nothing.Log.IsEmpty);

        using TableDelta full = Compare([Plain("a")], [Plain("b")]);
        using PolarsSchema rows = full.New.Schema, log = full.Log.Schema;
        foreach (TableDelta delta in new[] { first, nothing })
        {
            using PolarsSchema added = delta.New.Schema, changed = delta.Changed.Schema, logged = delta.Log.Schema;
            Assert.Equal(rows, added);
            Assert.Equal(rows, changed);
            Assert.Equal(log, logged);
        }
    }

    [Fact]
    public void A_table_may_have_key_columns_only()
    {
        using DataFrame was = DataFrame.FromColumns(new Series("Item", new[] { "a" })), now = DataFrame.FromColumns(new Series("Item", new[] { "a", "b" }));
        using TableDelta delta = TableDelta.Between(was, now, new(["Item"]), Now, "Test");

        Assert.Equal(["b"], Items(delta.New));
        Assert.True(delta.Changed.IsEmpty && delta.Log.IsEmpty);
    }

    [Fact]
    public void A_key_named_like_a_log_column_rules_out_only_logging()
    {
        using DataFrame was = Frame(Plain("a")).Rename("Site", "FIELD_NAME"), now = Frame(Plain("a") with { Days = 1 }).Rename("Site", "FIELD_NAME");
        DeltaRules rules = new(["Item", "FIELD_NAME"]);
        using TableDelta delta = TableDelta.Between(was, now, rules, Now, "Test");

        Assert.Equal(["a"], Items(delta.Changed));
        Assert.True(delta.Log.IsEmpty);
        Assert.Contains("FIELD_NAME", Assert.Throws<ArgumentException>(
            () => TableDelta.Between(was, now, rules with { Monitored = ["Days"] }, Now, "Test")).Message);
    }

    [Fact]
    public void Columns_only_the_table_has_are_not_compared()
    {
        using DataFrame was = Frame(Plain("a"), Plain("b")), all = Frame(Plain("a"), Plain("b") with { Ratio = 0.7 });
        using DataFrame now = all.Drop("Kind", "CalcDate");
        using TableDelta delta = TableDelta.Between(was, now, Rules, Now, "Test");

        Assert.Equal(["b"], Items(delta.Changed));
        Assert.Equal(["Item", "Site", "Days", "Ratio"], delta.Changed.Columns);
    }

    [Fact]
    public void Keys_that_identify_no_single_row_are_refused()
    {
        Line[] good = [Plain("a")], twice = [Plain("a"), Plain("a")], incomplete = [Plain("a") with { Site = null }];

        Assert.Contains("2 incoming rows share", Assert.Throws<ArgumentException>(() => Compare(good, twice)).Message);
        Assert.Contains("2 existing rows share", Assert.Throws<ArgumentException>(() => Compare(twice, good)).Message);
        Assert.Contains("1 incoming rows have a null", Assert.Throws<ArgumentException>(() => Compare(good, incomplete)).Message);
        Assert.Contains("1 existing rows have a null", Assert.Throws<ArgumentException>(() => Compare(incomplete, good)).Message);
    }

    [Fact]
    public void Rules_that_do_not_fit_the_table_are_refused()
    {
        Refused(new(["Item", "Sight"]), "Sight");
        Refused(Rules with { Monitored = ["Kynd"] }, "Kynd");
        Refused(Rules with { Excluded = ["CalculationDate"] }, "CalculationDate");
        Refused(Rules with { Monitored = ["CalcDate"] }, "CalcDate");
        Refused(Rules with { Monitored = ["Item"] }, "Item");
        Refused(Rules with { Excluded = ["Item"] }, "Item");
        Refused(new([]), "key");
        Refused(new(["Item", "Item"]), "twice: Item");
        Refused(Rules with { Monitored = ["Days", "Days"] }, "twice: Days");

        static void Refused(DeltaRules rules, string named) =>
            Assert.Contains(named, Assert.Throws<ArgumentException>(() => Compare([Plain("a")], [Plain("a")], rules)).Message);
    }

    [Fact]
    public void Incoming_columns_that_do_not_fit_the_table_are_refused()
    {
        using DataFrame was = Frame(Plain("a"));
        using DataFrame retyped = was.WithColumns(Pl.Col("Days").Cast(DataType.String));
        using DataFrame extra = was.WithColumns(Pl.Lit(1).Alias("Surplus"));
        using DataFrame keyless = was.Drop("Site");
        using DataFrame reserved = was.WithColumns(Pl.Lit(1).Alias("__delta_row"));

        Assert.Contains("Days (str, in the table i64)", Refusal(retyped));
        Assert.Contains("Surplus", Refusal(extra));
        Assert.Contains("Site", Refusal(keyless));
        Assert.Contains("__delta_row", Refusal(reserved));

        string Refusal(DataFrame now) => Assert.Throws<ArgumentException>(() => TableDelta.Between(was, now, Rules, Now, "Test")).Message;
    }

    /// <summary>Every table with a key, read from DuckDB twice: no difference, then one in a single cell.</summary>
    [WarehouseFact]
    public void The_warehouse_differs_only_where_it_was_changed()
    {
        string folder = Directory.CreateTempSubdirectory("qms-delta-").FullName;
        try
        {
            string path = Path.Combine(folder, "warehouse.duckdb");
            IReadOnlyList<ImportedTable> tables = SqliteImport.Run(WarehouseFactAttribute.Database, path);
            using var warehouse = new DuckDbAdbc(path);
            int compared = 0, edits = 0;
            foreach (ImportedTable table in tables)
            {
                using DataFrame keys = warehouse.Query(
                    $"SELECT unnest(constraint_column_names) AS name FROM duckdb_constraints() WHERE constraint_type = 'PRIMARY KEY' AND table_name = '{table.Name}'");
                if (keys.IsEmpty) continue;
                string[] key = [.. Items(keys).Cast<string>()];

                using DataFrame was = warehouse.Query($"SELECT * FROM \"{table.Name}\"");
                using DataFrame now = warehouse.Query($"SELECT * FROM \"{table.Name}\" ORDER BY random()");
                string[] others = [.. was.Columns.Except(key)];
                // The warehouse's own logs have FIELD_NAME in their key: their changes cannot be logged in turn.
                bool logged = !key.Contains("FIELD_NAME");
                DeltaRules rules = new(key, Monitored: logged ? others : []);
                using (TableDelta same = TableDelta.Between(was, now, rules, Now, "Test"))
                    Assert.True(same.New.IsEmpty && same.Changed.IsEmpty && same.Log.IsEmpty, table.Name);
                compared++;

                if (was.IsEmpty || others.Length == 0) continue;
                string touched = others[^1];
                using DataFrame numbered = now.WithRowIndex("n");
                // The first row that has a value there loses it.
                using DataFrame holding = numbered.Filter(Pl.Col(touched).IsNotNull());
                if (holding.IsEmpty) continue;
                using DataFrame edited = numbered
                    .WithColumns(Pl.When(Pl.Col("n") == Pl.Lit(Convert.ToInt64(holding["n"][0]))).Then(Pl.LitNull()).Otherwise(Pl.Col(touched)).Alias(touched))
                    .Drop("n");
                using TableDelta one = TableDelta.Between(was, edited, rules, Now, "Test");
                Assert.True(one is { New.Height: 0, Changed.Height: 1 } && one.Log.Height == (logged ? 1 : 0), table.Name);
                edits++;
                if (!logged) continue;
                Assert.Equal(touched, one.Log["FIELD_NAME"][0]);
                Assert.Null(one.Log["NEW_VALUE"][0]);
            }
            Assert.Equal(31, compared);
            Assert.Equal(31, edits);
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }
}
