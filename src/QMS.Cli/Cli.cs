using QMS.Core.Runs;
using System.CommandLine;
using System.CommandLine.Parsing;
using System.Globalization;
using Spectre.Console;

namespace QMS.Cli;

/// <summary>The arguments the commands share, and how they are shown.</summary>
internal static class Cli
{
    /// <summary>Who works at the command line: their name on the system. It asks nobody who they are, as whoever can write the files can do everything.</summary>
    public static QMS.Core.Accounts.Person Someone => new(Environment.UserName, Environment.UserName, QMS.Core.Accounts.Role.Admin);

    /// <summary>Says why something was refused; the exit code.</summary>
    public static int Refuse(string why)
    {
        AnsiConsole.MarkupLine($"[red]✖[/] {Markup.Escape(why)}");
        return 1;
    }

    /// <summary>A date written yyyy-MM-dd; with <paramref name="sunday"/>, one that ends a week, else the Sunday before is offered.</summary>
    public static Argument<DateOnly> Date(string name, string description, bool sunday = false)
    {
        // The Sunday is checked here, not by a validator: a validator reads the value, which throws where the date did not parse.
        return new Argument<DateOnly>(name)
        {
            Description = description,
            HelpName = sunday ? "yyyy-MM-dd, a Sunday" : "yyyy-MM-dd",
            CustomParser = result =>
            {
                string token = result.Tokens.Count == 1 ? result.Tokens[0].Value : "";
                if (!DateOnly.TryParseExact(token, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly day))
                    result.AddError($"{name}: '{token}' is not a date written yyyy-MM-dd.");
                else if (sunday && day.DayOfWeek != DayOfWeek.Sunday)
                    result.AddError($"{name}: a cut ends a week, and {day:yyyy-MM-dd} is a {day.DayOfWeek}. The Sunday before: {day.AddDays(-(int)day.DayOfWeek):yyyy-MM-dd}.");
                return day;
            },
        };
    }

    /// <summary>The as-of date of a step of the chain: asked for, not assumed, as today's would make old data look like months without demand.</summary>
    public static Argument<DateOnly> AsOf() => Date("as-of", "the day the data are seen from, usually their last");

    /// <summary>The settings file, which must exist if given; else ./qms.toml if it is there.</summary>
    public static Option<FileInfo?> Config() =>
        new("--config") { Description = $"the settings (TOML); else ./{QmsConfig.DefaultFile} if it is there (see qms.sample.toml)", HelpName = "qms.toml" };

    /// <summary>Runs <paramref name="work"/> under a spinner that says what it does.</summary>
    public static T Spin<T>(string doing, Func<T> work) =>
        AnsiConsole.Status().Spinner(Spinner.Known.Dots).SpinnerStyle(Style.Parse("cyan")).Start(Markup.Escape(doing), _ => work());

    /// <summary>A rule with the command's title, before its output.</summary>
    public static void Title(string title, string? detail = null)
    {
        AnsiConsole.Write(new Rule($"[bold cyan]{Markup.Escape(title)}[/]" + (detail == null ? "" : $" [grey]{Markup.Escape(detail)}[/]")).LeftJustified().RuleStyle("grey"));
    }

    /// <summary>A rounded table with bold headers, the first column left, the others right.</summary>
    public static Table Table(string? title, params string[] columns)
    {
        Table table = new Table().Border(TableBorder.Rounded).BorderColor(Color.Grey);
        if (title != null) table.Title($"[bold]{title}[/]");
        foreach (var (column, i) in columns.Select((c, i) => (c, i)))
            table.AddColumn(i == 0 ? new TableColumn($"[bold]{column}[/]").NoWrap() : new TableColumn($"[bold]{column}[/]").RightAligned().NoWrap());
        return table;
    }

    /// <summary>A note in grey, escaped.</summary>
    public static void Note(string text) => AnsiConsole.MarkupLine($"[grey]{Markup.Escape(text)}[/]");

    /// <summary>A percentage, or a grey dash for none.</summary>
    public static string Percent(double? value, string format = "P0") => value == null ? "[grey]-[/]" : value.Value.ToString(format, CultureInfo.CurrentCulture);
}
