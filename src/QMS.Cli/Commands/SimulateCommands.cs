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

/// <summary>qms simulate and qms fcl: the weeks played again, with each way of shipping and of filling containers.</summary>
internal static class SimulateCommands
{
    public static Command Simulate()
    {
        Argument<DateOnly> first = Cli.Date("first-cut", "the first week planned; then every week", sunday: true);
        Argument<DateOnly> last = Cli.Date("data-end", "the last day of the data");
        Option<bool> scaleSafety = new("--scale-safety") { Description = "safety stock for each policy's planning lead time (× √ of its weeks over the planned route's)" };
        Option<FileInfo?> config = Cli.Config();
        Command command = new("simulate", "Plays the weeks again with each shipping policy (quickest, sea, sea first) against the demand that came.")
        {
            first, last, scaleSafety, config,
        };
        command.SetAction(parsed =>
        {
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            DateOnly firstCut = parsed.GetValue(first), dataEnd = parsed.GetValue(last);
            bool scaled = parsed.GetValue(scaleSafety);
            const int warmup = 13;
            Cli.Title("qms simulate", $"from {firstCut:yyyy-MM-dd} to {dataEnd:yyyy-MM-dd}{(scaled ? ", safety stock scaled" : "")}");
            using PastInputs inputs = Cli.Spin("Reading the orders, routes and master data…", () => new PastInputs(file));
            var (masters, orderings) = inputs.Routes(file.CargoRules);
            List<PolicyOutcome> outcomes = AnsiConsole.Status().Spinner(Spinner.Known.Dots).SpinnerStyle(Style.Parse("cyan")).Start("Planning…", context =>
                RouteSimulation.Run(inputs.Data, masters, orderings, firstCut, dataEnd, warmup, cut => context.Status($"Planning the week of [cyan]{cut:yyyy-MM-dd}[/]…"), scaleSafety: scaled,
                    safety: file.SafetyParams, forecastSettings: file.ForecastParams));
            AnsiConsole.MarkupLine($"[bold]{outcomes[0].Items:N0}[/] items with a sea route and another; [bold]{outcomes[0].Weeks}[/] weeks measured after {warmup} of warm-up.");
            Cli.Note("Forecast: forecast at some cut; on demand: never, ordered as customers order. Lead times and freight are today's tables'; "
                + "orders arrive at the 60th percentile. " + (scaled ? "Safety stock for each policy's planning lead time." : "Safety stock for the planned route's lead time."));
            Table table = Cli.Table(null, "Items", "Policy", "Fill", "Short", "On hand", "Sea", "Other", "Sea kg", "Freight/kg", "Base", "Unknown");
            table.Columns[1].LeftAligned();
            foreach (var group in outcomes.GroupBy(o => o.Group))
            {
                double bestFill = group.Max(o => o.FillRate);
                foreach (PolicyOutcome o in group)
                    table.AddRow(
                        o == group.First() ? $"[bold]{Markup.Escape(o.Group)}[/] [grey]({o.Items:N0})[/]" : "", Markup.Escape(o.Policy.ToString()),
                        o.FillRate == bestFill ? $"[bold green]{o.FillRate:P1}[/]" : $"{o.FillRate:P1}", $"{o.ShortUnitWeeks:N0}",
                        $"{o.OnHandUnitWeeks / Math.Max(o.Weeks, 1):N0}", $"{o.SeaShipments:N0}", $"{o.FastShipments:N0}", $"{o.SeaShare:P0}",
                        $"{o.FreightPerKg:N0}", $"{o.FreightBase:N0}", $"{o.UnknownFreight:N0}");
                if (group.Key != outcomes[^1].Group) table.AddEmptyRow();
            }
            AnsiConsole.Write(table);
            return 0;
        });
        return command;
    }

    public static Command Fcl()
    {
        Argument<DateOnly> first = Cli.Date("first-cut", "the first week planned; then every week", sunday: true);
        Argument<DateOnly> last = Cli.Date("data-end", "the last day of the data");
        Option<string?> hub = new("--hub") { Description = "the vendor every sea-only item ships through (its lane for all); else each item's own best", HelpName = "vendor" };
        Option<double[]> factors = new("--container-factors")
        {
            Description = "container prices to try, as multiples of each lane's LCL charge for 7.5 t",
            HelpName = "x",
            AllowMultipleArgumentsPerToken = true,
            DefaultValueFactory = _ => [0.5, 1.0, 1.5, 2.2],
        };
        Option<int> horizon = new("--horizon") { Description = "weeks the consolidation looks ahead", DefaultValueFactory = _ => 8 };
        Option<double?> storage = new("--storage") { Description = "yen a cubic metre a week of stock on hand (default 300)", HelpName = "yen" };
        Option<double?> capital = new("--capital") { Description = "capital cost a year, a share of the stock's value (default 0.05)", HelpName = "share" };
        Option<double?> domestic = new("--domestic") { Description = "yen a shipment for customs clearance and delivery in Japan (default: the freight tariffs' sea charges at the port, else 35,000)", HelpName = "yen" };
        Option<FileInfo?> config = Cli.Config();
        Option<bool> fitSafety = new("--fit-safety")
        {
            Description = "fit the consolidated items' safety-stock scale on the early weeks to today's service, and judge it on the late (first container price)",
        };
        Option<bool> seaOnly = new("--sea-only") { Description = "nothing flies: no bridge for what falls short before the sea comes" };
        Option<double?> bridgeTo = new("--bridge-to")
        {
            Description = "the share of the safety stock a bridge flies up to: 1 the whole, 0 only to keep the stock from running out (default [mrp] bridge_to, else 1)",
            HelpName = "share",
            CustomParser = result =>
            {
                string token = result.Tokens.Count == 1 ? result.Tokens[0].Value : "";
                if (double.TryParse(token, NumberStyles.Float, CultureInfo.InvariantCulture, out double share) && share is >= 0 and <= 1) return share;
                result.AddError($"--bridge-to is a share of the safety stock, 0 to 1, not '{token}'.");
                return null;
            },
        };
        Option<bool> exact = new("--exact") { Description = "consolidate line by line (slower) rather than by the kilograms of each due week" };
        Option<double?> fill = new("--target-fill") { Description = "scale each policy's safety stock to the least that serves this share of the forecast items' demand (e.g. 0.75)", HelpName = "share" };
        Command command = new("fcl", "Plays the weeks again for the consolidated items: shipped as today (two a week), a vendor's week pooled, or consolidated into 20GP containers.")
        {
            first, last, hub, factors, horizon, storage, capital, domestic, fill, exact, fitSafety, config, seaOnly, bridgeTo,
        };
        command.SetAction(parsed =>
        {
            DateOnly firstCut = parsed.GetValue(first), dataEnd = parsed.GetValue(last);
            QmsConfig file = QmsConfig.Find(parsed.GetValue(config));
            MrpParams mrp = parsed.GetValue(bridgeTo) is double share ? file.MrpParams with { BridgeTo = share } : file.MrpParams;
            string? through = parsed.GetValue(hub) ?? file.Consolidation?.Hub;
            double[] containerFactors = parsed.GetValue(factors) ?? [1.0];
            Holding fromFile = file.Holding?.ToHolding() ?? new();
            Holding holding = fromFile with
            {
                StoragePerM3Week = parsed.GetValue(storage) ?? fromFile.StoragePerM3Week,
                CapitalPerYear = parsed.GetValue(capital) ?? fromFile.CapitalPerYear,
            };
            const int warmup = 13;
            Cli.Title("qms fcl", $"from {firstCut:yyyy-MM-dd} to {dataEnd:yyyy-MM-dd}{(through == null ? "" : ", all through " + through)}");
            using PastInputs inputs = Cli.Spin("Reading the orders, routes and master data…", () => new PastInputs(file));
            var (masters, orderings) = inputs.Routes(file.CargoRules);
            double perShipment = parsed.GetValue(domestic) ?? PortCharges.Of(Stores.Freight(file)?.On(dataEnd));
            double? targetFill = parsed.GetValue(fill);
            using DataFrame fitted = inputs.PortFreight(dataEnd).ToDataFrame();
            Dictionary<string, Lane> lanes = FclSimulation.Lanes(fitted.AsQueryable<FreightFit>()).ToDictionary(l => l.Key, l => l.Value with { Domestic = perShipment });
            Dictionary<string, AirLane>? air = parsed.GetValue(seaOnly) ? null : FclSimulation.AirLanes(fitted.AsQueryable<FreightFit>());
            if (through != null)
            {
                try { through = FclSimulation.ResolveHub(through, inputs.VendorCodes(), lanes); }
                catch (ArgumentException e)
                {
                    AnsiConsole.MarkupLine($"[red]{Markup.Escape(e.Message)}[/]");
                    return 1;
                }
            }
            Table rates = Cli.Table("Lanes", "Vendor", "LCL base", "LCL a ton", "Container (x1)", "Breakeven", "Air base", "Air a kg");
            foreach (var (vendor, lane) in lanes.OrderBy(l => l.Key).Where(l => through == null || l.Key == through))
                rates.AddRow(
                    Markup.Escape(vendor), $"{lane.LclBase:N0}", $"{lane.LclPerTon:N0}", $"{lane.Container.Price:N0}", "7.5 t",
                    air?.GetValueOrDefault(vendor) is AirLane a ? $"{a.Base:N0}" : "[grey]-[/]", air?.GetValueOrDefault(vendor) is AirLane b ? $"{b.PerKg:N0}" : "[grey]-[/]");
            AnsiConsole.Write(rates);

            FclRun run = AnsiConsole.Status().Spinner(Spinner.Known.Dots).SpinnerStyle(Style.Parse("cyan")).Start("Planning…", context =>
                FclSimulation.Run(inputs.Data, masters, inputs.Goods(), file.CargoRules, orderings, lanes, firstCut, dataEnd, holding, warmup, parsed.GetValue(horizon),
                    cut => context.Status($"Planning the week of [cyan]{cut:yyyy-MM-dd}[/]…"), containerFactors, through, targetFill, parsed.GetValue(exact), parsed.GetValue(fitSafety), file.SafetyParams, file.ForecastParams, mrp,
                    air));
            List<FclOutcome> outcomes = run.Outcomes;
            int foreign = run.Items.Count(i => i.RouteVendor != i.VendorCode);
            AnsiConsole.MarkupLine($"[bold]{outcomes[0].Items:N0}[/] sea-only items with demand; [bold]{outcomes[0].Weeks}[/] weeks measured after {warmup} of warm-up."
                + (through == null ? "" : $" {foreign:N0} have no sea route of {Markup.Escape(through)}'s and take its median lead time."));
            Cli.Note($"Holding: {holding.StoragePerM3Week:N0} yen a m³ a week and {holding.CapitalPerYear:P0} a year of the value on hand. "
                + $"Customs and delivery {perShipment:N0} yen a shipment. Freight of the orders placed in the weeks measured, wherever they arrive."
                + (air == null ? " Nothing flies." : $" Bridges fly up to {mrp.BridgeTo:P0} of the safety stock.")
                + (targetFill == null ? "" : $" Safety stock scaled for each policy to the least that serves {targetFill:P0} of the forecast items' demand."));
            bool unproven = outcomes.Any(o => o.NotProven > 0);
            Table table = Cli.Table(
                null, ["Container", "Policy", "Safety", "Fill", "Forecast", "On demand", "Shipments", "Containers", "Sea t", "Freight", "Yen/kg", "Air t", "Air ¥", "Domestic",
                    "Holding", "Total", "End stock", .. unproven ? ["Unproven"] : Array.Empty<string>()]);
            foreach (var group in outcomes.GroupBy(o => o.ContainerFactor))
            {
                double best = group.Min(o => o.Cost);
                foreach (FclOutcome o in group)
                    table.AddRow(
                    [
                        o == group.First() ? $"[bold]x{o.ContainerFactor:0.##}[/]" + (through == null ? "" : $" [grey]{lanes[through].Container.Price * o.ContainerFactor:N0}[/]") : "",
                        o.Policy.ToString(), $"x{o.SafetyScale:0.00}", $"{o.FillRate:P1}", $"{o.ForecastFill:P1}", $"{o.OnDemandFill:P1}", $"{o.Shipments:N0}",
                        $"{o.Containers:N0}", $"{o.Kg / 1000:N1}", $"{o.Freight:N0}", $"{o.Freight / Math.Max(o.Kg, 1):N1}", $"{o.AirKg / 1000:N1}", $"{o.AirFreight:N0}",
                        $"{o.Domestic:N0}", $"{o.HoldingCost:N0}", o.Cost == best ? $"[bold green]{o.Cost:N0}[/]" : $"{o.Cost:N0}", $"{o.EndValue:N0}",
                        .. unproven ? [o.NotProven == 0 ? "" : $"[yellow]{o.NotProven:N0}[/]"] : Array.Empty<string>(),
                    ]);
                if (group.Key != outcomes[^1].ContainerFactor) table.AddEmptyRow();
            }
            AnsiConsole.Write(table);

            if (run.Fit is SafetyFit fit)
            {
                AnsiConsole.MarkupLine(
                    $"Safety stock fitted on {fit.EarlyWeeks} weeks: today serves [bold]{fit.TargetFill:P1}[/] of the forecast items' demand; consolidated reaches it "
                    + $"with [bold]x{fit.Scale:0.00}[/] of the safety stock. Judged on the {fit.LateWeeks} weeks after:");
                Table judged = Cli.Table(null, "Policy", "Safety", "Forecast fill", "Shipments", "Containers", "Freight", "Air ¥", "Domestic", "Holding", "Total", "End stock");
                foreach (FclOutcome o in new[] { fit.Today, fit.Pooled, fit.Consolidated })
                    judged.AddRow(o.Policy.ToString(), $"x{o.SafetyScale:0.00}", $"{o.ForecastFill:P1}", $"{o.Shipments:N0}", $"{o.Containers:N0}", $"{o.Freight:N0}", $"{o.AirFreight:N0}",
                        $"{o.Domestic:N0}", $"{o.HoldingCost:N0}", $"{o.Cost:N0}", $"{o.EndValue:N0}");
                AnsiConsole.Write(judged);
            }
            return 0;
        });
        return command;
    }
}
