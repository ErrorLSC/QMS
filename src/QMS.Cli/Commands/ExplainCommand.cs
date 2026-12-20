using QMS.Core.Runs;
using System.CommandLine;
using System.Globalization;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Route;
using Spectre.Console;

namespace QMS.Cli.Commands;

/// <summary>qms explain: what the learnt forecast's features say.</summary>
internal static class ExplainCommand
{
    public static Command Create()
    {
        Argument<DateOnly> cut = Cli.Date("cut", "the model is trained at this cut", sunday: true);
        Argument<DateOnly> last = Cli.Date("data-end", "the last day of the data: the weeks after the cut up to it test the model");
        Option<FileInfo?> config = Cli.Config();
        Command command = new("explain", "What the learnt forecast's features do: each shuffled on the weeks after the cut (permutation importance).") { cut, last, config };
        command.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            DateOnly at = parsed.GetValue(cut), dataEnd = parsed.GetValue(last);
            Cli.Title("qms explain", $"trained at {at:yyyy-MM-dd}, tested to {dataEnd:yyyy-MM-dd}");
            using PastInputs inputs = Cli.Spin("Reading the orders…", () => new PastInputs(file));
            MlExplanation explained = Cli.Spin("Training at the cut and shuffling each feature…",
                () => MlForecast.Explain(inputs.Data.Lines, inputs.Data.Replacements, inputs.Data.Costs, at, dataEnd));
            ShowExplanation(explained);
            return 0;
        });
        return command;
    }

    private static void ShowExplanation(MlExplanation e)
    {
        Dictionary<string, string> meaning = new()
        {
            ["Sum1"] = "demand, last week",
            ["Sum4"] = "demand, 4 weeks",
            ["Sum13"] = "demand, 13 weeks",
            ["Sum26"] = "demand, 26 weeks",
            ["Busy13"] = "weeks ordered, /13",
            ["Busy52"] = "weeks ordered, /52",
            ["Age"] = "weeks since first",
            ["Idle"] = "weeks since last",
            ["Size"] = "mean order week",
            ["Weighted"] = "weighted mean",
            ["Cost"] = "unit cost",
        };
        AnsiConsole.Write(new Panel(new Markup(
                $"Trained at [bold]{e.Cut:yyyy-MM-dd}[/] on [bold]{e.TrainingRows:N0}[/] samples; tested on [bold]{e.TestRows:N0}[/] after it, up to {e.Until:yyyy-MM-dd}.\n"
                + $"Mean weekly demand {e.MeanLabel:0.000}. RMSE [bold]{e.Rmse:0.000}[/] (forecasting 0: {e.ZeroRmse:0.000}), "
                + $"MAE [bold]{e.Mae:0.000}[/] (forecasting 0: {e.MeanLabel:0.000}).\n"
                + "[grey]Each feature shuffled 3 times: the rise of the error is its importance. The model forecasts the mean, which RMSE "
                + "scores; MAE rewards the median, 0 for most items. Gain: the trees' own share, learnt in training.[/]"))
            .Header("[bold cyan] ML forecast: what each feature does [/]").Border(BoxBorder.Rounded));

        Table table = Cli.Table(null, "#", "Feature", "RMSE +", "by RMSE", "MAE +", "Gain");
        table.Columns[0].RightAligned();
        table.Columns[1].LeftAligned();
        table.Columns[3].LeftAligned();
        double top = Math.Max(e.Features.Max(f => f.RmseIncrease), 1e-12);
        foreach (var (f, rank) in e.Features.Select((f, i) => (f, i + 1)))
        {
            double rmse = f.RmseIncrease / e.Rmse, mae = f.MaeIncrease / e.Mae;
            string Colour(double share) => share >= 0.05 ? "green" : share >= 0.005 ? "yellow" : share > -0.005 ? "grey" : "red";
            int width = (int)Math.Round(Math.Max(f.RmseIncrease, 0) / top * 16);
            string name = meaning.GetValueOrDefault(f.Feature, f.Feature.StartsWith("Place") ? "warehouse " + f.Feature[6..] : "");
            table.AddRow(
                $"{rank}",
                $"[{Colour(rmse)}]{Markup.Escape(f.Feature),-8}[/] [grey]{Markup.Escape(name)}[/]",
                $"[{Colour(rmse)}]{rmse:+0.0%;-0.0%}[/]",
                $"[{Colour(rmse)}]{new string('█', width)}[/]",
                $"[{Colour(mae)}]{mae:+0.0%;-0.0%}[/]",
                $"{f.GainShare:0.0%}");
        }
        AnsiConsole.Write(table);
    }
}
