using System.Globalization;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Network;
using QMS.Core.Storage;

namespace QMS.Core.Runs;

/// <summary>A row of PLAN_PARAMETERS: a parameter as a step of the run took it.</summary>
public sealed record PlanParameter(string Step, string Name, string Value);

/// <summary>A parameter of the calculation, as the pages explain it.</summary>
/// <param name="Name">Its key in the settings file; of one the code fixes, a name of the same kind.</param>
/// <param name="Unit">How its value is to be read (<see cref="PlanParameters.Say"/>).</param>
/// <param name="Steps">The steps of the chain that take it.</param>
/// <param name="Of">Its value by a settings file, as text whatever the culture; "" where none is set.</param>
/// <param name="Unset">What it means that none is set.</param>
/// <param name="Fixed">No setting: part of the method.</param>
public sealed record ParameterInfo(
    string Name, string Group, string Label, string Meaning, string Unit, IReadOnlyList<string> Steps, Func<QmsConfig, string> Of, string Unset = "Not set", bool Fixed = false);

/// <summary>
/// The parameters a plan is calculated with: what each means, and their values kept with every run (PLAN_PARAMETERS, a table
/// of the plan like any other: drafted, published, a scenario's own). The settings file says only what the next run will take.
/// </summary>
public static class PlanParameters
{
    public const string Name = "PLAN_PARAMETERS";

    public static readonly string[] Key = ["Step", "Name"];

    public const string Number = "", Share = "share", Yen = "yen", Weeks = "weeks", Days = "days", Kg = "kg", Litres = "litres", Density = "kg/m³", Text = "text", Methods = "methods", Trucks = "trucks";

    private static readonly string[]
        Classify = ["classify"], Statistic = ["classify", "forecast", "safety", "mrp", "consolidate", "inventory"], Forecast = ["forecast", "safety", "mrp", "consolidate", "inventory"],
        Consumption = ["mrp", "consolidate", "inventory"], Safety = ["safety"], Goods = ["safety", "mrp", "consolidate", "alerts"], Orders = ["mrp", "consolidate"], Mrp = ["mrp"],
        Containers = ["consolidate"], Inventory = ["inventory"];

    /// <summary>Every parameter, in the order the calculation takes them.</summary>
    public static readonly IReadOnlyList<ParameterInfo> All =
    [
        new("forecast.demand_date", "Demand history", "Demand date", "The date an order line counts as demand: the date requested by the customer, or the order date.", Text, Statistic, f => f.DemandDate == DemandDate.Ordered ? "ordered" : "requested"),
        new("calendar.week_start", "Demand history", "First day of the week", "The day on which a planning week begins. Statistics always use weeks from Monday.", Text, Inventory, f => f.CalendarSettings.WeekStart.ToString()),
        Method("classify.decay", "Demand history", "Weekly weight decay", "The weight of each week relative to the following one. Recent weeks count more.", Number, Statistic, N(new ClassifierParams().DecayFactor)),
        Method("classify.cap_quantile", "Demand history", "Outlier cap", "Weekly demand above this quantile of the item's history is reduced to it.", Share, Statistic, N(new ClassifierParams().CapQuantile)),

        Method("classify.new_item_weeks", "Demand classification", "New item", "Items with a history of up to this many weeks are classified as new. The demand types are checked in the order listed here; items that match none are intermittent.", Weeks, Classify, N(new ClassifierParams().NewItemWeeks)),
        Method("classify.single_zero_ratio", "Demand classification", "Single demand", "More than this share of weeks is without demand, with no demand in the last 13 weeks.", Share, Classify, N(new ClassifierParams().SingleZeroRatio)),
        Method("classify.intermittent_zero_ratio", "Demand classification", "Intermittent demand", "More than this share of weeks is without demand.", Share, Classify, N(new ClassifierParams().IntermittentZeroRatio)),
        Method("classify.steady_cv", "Demand classification", "Steady demand", "The coefficient of variation of weekly demand is below this value, and less than 60% of weeks are without demand.", Number, Classify, N(new ClassifierParams().SteadyCV)),
        Method("classify.trend_slope", "Demand classification", "Trended demand", "The trend changes by more than this many pieces per week, and by more than 5% of average demand.", Number, Classify, N(new ClassifierParams().TrendSlope)),
        Method("classify.seasonal_strength", "Demand classification", "Seasonal demand", "The seasonal pattern is stronger than this value, and than 40% of the demand deviation.", Number, Classify, N(new ClassifierParams().SeasonalStrength)),
        Method("classify.burst_cv", "Demand classification", "Burst demand", "The coefficient of variation of weekly demand is above this value, with a recent week more than three times the average of the last 12 weeks.", Number, Classify, N(new ClassifierParams().BurstCV)),

        new("forecast.horizon_weeks", "Forecast", "Planning horizon", "The number of weeks forecast and planned. Lead times beyond it use the forecast of the last week.", Weeks, Statistic, f => N(f.ForecastParams.HorizonWeeks)),
        new("forecast.methods_by_type", "Forecast", "Forecast methods", "The forecast method of each demand type. Types not listed use their own method.", Methods, Forecast, f => Pairs(f.ForecastParams.MethodsByType), "Each type uses its own method"),
        new("forecast.consumption_backward_weeks", "Forecast consumption", "Backward consumption", "The weeks before the requested date whose forecast a known order consumes.", Weeks, Consumption, f => N(f.ForecastParams.ConsumeBackwardWeeks)),
        new("forecast.consumption_forward_weeks", "Forecast consumption", "Forward consumption", "The weeks after the requested date whose forecast a known order consumes.", Weeks, Consumption, f => N(f.ForecastParams.ConsumeForwardWeeks)),
        new("forecast.consumption_outlier_share", "Forecast consumption", "Limit per order", "The maximum share of a week's forecast one order can consume.", Share, Consumption, f => N(f.ForecastParams.ConsumeOutlierShare), "No limit"),

        new("safety.service_levels", "Safety stock", "Target service levels by class", "The target service level of each class of annual usage value (A, B, C by Pareto share within the warehouse) and demand variability (X, Y, Z by quantile of the coefficient of variation). Where set, it replaces the minimum and maximum service level.", Text, Safety, f => Matrix(f.SafetyParams.Matrix), "Minimum to maximum by variability, lead time and cost"),
        new("safety.min_service_level", "Safety stock", "Minimum service level", "The lowest target service level. The target rises with demand variability and lead time, and falls with cost. Not used where target service levels by class are set.", Share, Safety, f => N(f.SafetyParams.MinServiceLevel)),
        new("safety.max_service_level", "Safety stock", "Maximum service level", "The highest target service level. Not used where target service levels by class are set.", Share, Safety, f => N(f.SafetyParams.MaxServiceLevel)),
        new("safety.scale", "Safety stock", "Safety stock factor", "The calculated safety stock is multiplied by this factor.", Number, Safety, f => N(f.SafetyParams.Scale)),
        new("safety.calibration", "Safety stock", "Calibration by group", "Factors by demand type and lead time in weeks, adopted by a manager from a backtest of the safety stock policies, by which the calculated safety stock is multiplied as well. Other groups use 1.", Text, Safety, f => Calibration(f.SafetyParams.Calibration), "None"),
        new("safety.methods_by_type", "Safety stock", "Safety stock formulas", "The formula of each demand type. Types not listed use their own formula.", Methods, Safety, f => Pairs(f.SafetyParams.MethodsByType), "Each type uses its own formula"),
        new("safety.source_wait", "Safety stock", "Delay at the supplying warehouse", "The share of the supplying warehouse's lead time that a supplied warehouse waits on average for items out of stock there.", Share, Safety, f => N(f.SafetyParams.SourceWait)),

        new("mrp.use_moq", "Order quantity", "Apply minimum order quantity", "Orders are raised to the item's minimum order quantity.", Text, Orders, f => Flag(f.MrpParams.UseMoq)),
        new("mrp.min_moq", "Order quantity", "Minimum quantity, all items", "The lowest order quantity where the minimum order quantity applies.", Number, Orders, f => N(f.MrpParams.MinMoq)),
        new("mrp.use_lots", "Order quantity", "Apply lot size", "Orders are rounded to a multiple of the item's lot size.", Text, Orders, f => Flag(f.MrpParams.UseLots)),
        new("mrp.round_up_to_lots", "Order quantity", "Round up to lot size", "Lot sizes are rounded up instead of to the nearest multiple.", Text, Orders, f => Flag(f.MrpParams.RoundUpToLots)),
        new("mrp.round_up_pieces", "Order quantity", "Round up to whole pieces", "Fractions of a piece are rounded up instead of to the nearest piece.", Text, Orders, f => Flag(f.MrpParams.RoundUpPieces)),
        new("mrp.bridge_to", "Order quantity", "Air bridge level", "The share of the safety stock restored by air freight until the sea shipment arrives.", Share, Orders, f => N(f.MrpParams.BridgeTo)),
        new("mrp.overstock_quantile", "Stock health", "Over stock quantile", "Stock above the safety stock and one replenishment cycle's demand at this quantile, or the minimum order quantity where larger, is over stock.", Share, Mrp, f => N(f.MrpParams.OverstockQuantile)),
        new("demand_priority.sequence", "Supply allocation", "Demand priority sequence", "The keys by which demand within the lead time is served where supply falls short, the first deciding first: the allocation sequence below (commitment), the order line's own priority from the ERP (order), and the rank of its customer type (customer). Demand without a value at a key comes after all that have one. Stock allocated in the ERP is always served first.", Text, Mrp, f => string.Join(", ", f.NettingParams.Demand.Sequence)),
        new("demand_priority.customer_ranks", "Supply allocation", "Customer priorities", "The ranks of the customer types, 1 served first, maintained on the Customer priorities page.", Text, Mrp, f => string.Join("; ", f.NettingParams.Demand.CustomerRanks.Select(r => $"{r.CustomerType} {r.Rank}")), "None"),
        new("netting.priority", "Supply allocation", "Allocation sequence", "The sequence in which short supply is allocated: committed orders (COM_ORDER), committed forecast (COM_FCST), new orders within the forecast (NEW_ORDER), unforeseen orders (UNF_ORDER) and new forecast (NEW_FCST).", Text, Mrp, f => string.Join(", ", f.NettingParams.Priority)),
        new("rtf.planned", "Supply allocation", "Commit planned orders", "Planned orders count as supply in the return to forecast, in addition to stock and open purchase orders.", Text, Mrp, f => Flag(f.RtfParams.Planned)),

        new("cargo.consolidated_lines", "Goods and weight", "Consolidated business lines", "Business lines shipped by sea and consolidated into containers.", Text, Goods, f => string.Join(", ", f.CargoRules.ConsolidatedLines), "None"),
        new("cargo.never_fly_groups", "Goods and weight", "No air freight: product groups", "Product groups that cannot be shipped by air if the description contains the word below.", Text, Goods, f => string.Join(", ", f.CargoRules.NeverFlyGroups), "None"),
        new("cargo.never_fly_word", "Goods and weight", "No air freight: word", "The word in the item description that excludes air freight.", Text, Goods, f => f.CargoRules.NeverFlyWord ?? "", "None"),
        new("cargo.never_fly_digits", "Goods and weight", "No air freight: item number length", "Item numbers with this many digits cannot be shipped by air if the description contains the word, whatever their product group.", Number, Goods, f => N(f.CargoRules.NeverFlyDigits), "Not applied"),
        new("cargo.max_air_kg", "Goods and weight", "Maximum air bridge weight", "Heavier order lines are shipped entirely by sea.", Kg, Goods, f => N(f.CargoRules.MaxAirKg), "No limit"),
        new("cargo.gross_factor", "Goods and weight", "Gross weight factor", "Gross weight is net weight multiplied by this factor.", Number, Goods, f => N(f.CargoRules.GrossFactor)),
        new("cargo.never_fly_density", "Goods and weight", "Density: goods without air freight", "Used to calculate volume from gross weight.", Density, Goods, f => N(f.CargoRules.NeverFlyDensity)),
        new("cargo.consolidated_density", "Goods and weight", "Density: other consolidated goods", "Used to calculate volume from gross weight.", Density, Goods, f => N(f.CargoRules.ConsolidatedDensity)),
        new("cargo.other_density", "Goods and weight", "Density: all other goods", "Used to calculate volume from gross weight.", Density, Goods, f => N(f.CargoRules.OtherDensity)),

        new("holding.storage_per_m3_week", "Holding cost", "Storage", "Storage cost per cubic metre and week.", Yen, Orders, f => N(Holding(f).StoragePerM3Week)),
        new("holding.capital_per_year", "Holding cost", "Capital", "Annual capital cost as a share of stock value.", Share, Orders, f => N(Holding(f).CapitalPerYear)),
        new("holding.max_early_weeks", "Holding cost", "Maximum early arrival", "The maximum number of weeks goods may arrive by container before they are required.", Weeks, Containers, f => N(Holding(f).MaxEarlyWeeks)),

        new("consolidation.hub", "Container loading", "Hub", "The vendor through which all consolidated goods are shipped.", Text, Containers, f => f.ConsolidationSettings().Hub ?? "", "Each item's own vendor"),
        Method("consolidation.container_kg", "Container loading", "Container payload", "The maximum gross weight of a 20-foot container, for a lane without a container in the freight tariffs.", Kg, Containers, N(ContainerType.StandardKg)),
        Method("consolidation.container_litres", "Container loading", "Container volume", "The usable volume of a 20-foot container, for a lane without a container in the freight tariffs.", Litres, Containers, N(ContainerType.StandardLitres)),
        Method("consolidation.port_charge", "Container loading", "Port charges assumed", "The charge per sailing for customs clearance and delivery, for a port without charges in the freight tariffs.", Yen, Containers, N(PortCharges.Assumed)),
        new("consolidation.horizon", "Container loading", "Consolidation horizon", "The number of weeks planned ahead for sailings.", Weeks, Containers, f => N(f.ConsolidationSettings().Horizon)),
        new("consolidation.safety_scale", "Container loading", "Safety stock share", "The share of the safety stock applied to consolidated items.", Share, Containers, f => N(f.ConsolidationSettings().SafetyScale)),
        new("consolidation.max_wait", "Container loading", "Maximum waiting time", "The number of weeks finished goods may wait at the vendor for a fuller container.", Weeks, Containers, f => N(f.ConsolidationSettings().MaxWait)),
        new("consolidation.stuck_days", "Container loading", "Overdue limit", "Purchase order lines not shipped this many days after the expected ready date are excluded and listed for follow-up.", Days, Containers, f => N(f.ConsolidationSettings().StuckDays)),

        Method("network.most_early", "Truck loading", "Maximum early departure", "The number of weeks goods may leave early to share a truck.", Weeks, Mrp, N(Transfers.MostEarly)),
    ];

    private static readonly Dictionary<string, ParameterInfo> ByName = All.ToDictionary(p => p.Name);

    public static ParameterInfo? Find(string name) => ByName.GetValueOrDefault(name);

    /// <summary>What a run kept, by the names of now: those of containers began with box_ once.</summary>
    internal static List<PlanParameter> Kept(DataFrame rows) =>
        [.. rows.AsQueryable<PlanParameter>().ToList().Select(p => p with { Name = p.Name.Replace("consolidation.box_", "consolidation.container_") })];

    private static ParameterInfo Method(string name, string group, string label, string meaning, string unit, IReadOnlyList<string> steps, string value) =>
        new(name, group, label, meaning, unit, steps, _ => value, Fixed: true);

    private static Holding Holding(QmsConfig file) => file.Holding?.ToHolding() ?? new();

    private static string N(double? value) => value?.ToString("R", CultureInfo.InvariantCulture) ?? "";

    /// <summary>A matrix as kept with the run: "A 90/87/85%; B ...; C ...; X to the 33.33% quantile, Y to 66.67%; A 80%, B 95% of value".</summary>
    public static string Matrix(ServiceMatrix? m)
    {
        if (m == null) return "";
        static string P(double v) => (v * 100).ToString("0.##", CultureInfo.InvariantCulture);
        string cells = string.Join("; ", new[] { ("A", m.A), ("B", m.B), ("C", m.C) }.Select(r => $"{r.Item1} {string.Join("/", r.Item2.Select(P))}%"));
        return $"{cells} (X/Y/Z); X to the {P(m.XQuantile)}% quantile of CV, Y to {P(m.YQuantile)}%; A {P(m.AShare)}%, B {P(m.BShare)}% of annual usage value";
    }

    /// <summary>Factors as kept with the run: "Intermittent Demand 1-4 weeks ×0.75; ...".</summary>
    public static string Calibration(IReadOnlyList<GroupFactor> factors) =>
        string.Join("; ", factors.Select(f => $"{f.DemandType} {f.LeadBand} weeks ×{f.Factor.ToString("0.##", CultureInfo.InvariantCulture)}"));

    private static string Flag(bool value) => value ? "yes" : "no";

    private static string Pairs(IReadOnlyDictionary<string, string> methods) => string.Join("; ", methods.OrderBy(m => m.Key, StringComparer.Ordinal).Select(m => $"{m.Key} = {m.Value}"));

    /// <summary>The trucks of a value of network.trucks.</summary>
    public static List<TruckType> Fleet(string value) =>
        [.. value.Split("; ", StringSplitOptions.RemoveEmptyEntries).Select(t => t.Split('|')).Select(t => new TruckType(t[0], D(t[1]), D(t[2]), D(t[3]), D(t[4])))];

    private static double D(string value) => double.Parse(value, CultureInfo.InvariantCulture);

    /// <summary>A value for people to read.</summary>
    public static string Say(ParameterInfo p, string value)
    {
        string Plain() => D(value).ToString("#,0.####", CultureInfo.InvariantCulture);
        return value == "" ? p.Unset : p.Unit switch
        {
            Text => value is "yes" or "no" or "ordered" or "requested" ? char.ToUpperInvariant(value[0]) + value[1..] : value,
            Methods => value.Replace(" = ", ": "),
            Trucks => string.Join("; ", Fleet(value).Select(t => t.Name)),
            Share => (D(value) * 100).ToString("#,0.##", CultureInfo.InvariantCulture) + "%",
            Yen => "¥" + Plain(),
            Number => Plain(),
            _ => $"{Plain()} {p.Unit}",
        };
    }

    /// <summary>Keeps with the run what <paramref name="steps"/> took of the settings; what the other steps took stays, as their tables do.</summary>
    public static void Record(ITableStore store, IReadOnlyCollection<string> steps, QmsConfig file)
    {
        List<PlanParameter> kept = [];
        // The whole chain leaves nothing of a run before it.
        if (!Chain.Names.All(steps.Contains))
            using (DataFrame before = store.Read(Name)) kept = [.. Kept(before).Where(p => !steps.Contains(p.Step))];
        using DataFrame rows = DataFrame.From<PlanParameter>([.. kept, .. All.SelectMany(p => p.Steps.Where(steps.Contains).Select(s => new PlanParameter(s, p.Name, p.Of(file))))]);
        store.Replace(Name, rows, new DeltaRules(Key));
    }
}
