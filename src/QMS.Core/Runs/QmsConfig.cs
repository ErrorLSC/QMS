using System.Globalization;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Network;
using QMS.Core.Planning;
using Tomlyn;
using Tomlyn.Model;
using QMS.Core.Storage;

namespace QMS.Core.Runs;

/// <summary>[consolidation]: how `qms consolidate` (and `run` after mrp) consolidates; a key left out takes the code's default.</summary>
public sealed record ConsolidationConfig(string? Hub, int? Horizon, double? SafetyScale, int? MaxWait = null, int? StuckDays = null);

/// <summary>
/// [lake]: where QMS keeps its tables as Iceberg tables, a directory (relative to the settings file); the chain's
/// commands need it.
/// </summary>
/// <param name="Review">Whether plans go to the draft and wait to be published (<c>qms lake publish</c>).</param>
public sealed record LakeConfig(string? Path, bool? Review = null);

/// <summary>
/// [overrides]: the planners' SQLite file (relative to the settings file): their decisions and what-if scenarios. The API
/// reads the same file (Qms:Overrides).
/// </summary>
public sealed record OverridesConfig(string? Path);

/// <summary>[warehouse]: the warehouse's SQLite database (relative to the settings file), which is imported into the lake and only read.</summary>
public sealed record WarehouseConfig(string? Path);

/// <summary>[cargo]: which goods are consolidated and which may never fly, the packing factor and the densities.</summary>
public sealed record CargoConfig(
    IReadOnlyList<string>? ConsolidatedLines, IReadOnlyList<string>? NeverFlyGroups, string? NeverFlyWord, double? GrossFactor, double? NeverFlyDensity,
    double? ConsolidatedDensity, double? OtherDensity, double? MaxAirKg = null, int? NeverFlyDigits = null)
{
    public CargoRules ToRules()
    {
        CargoRules d = CargoRules.None;
        return new(
            ConsolidatedLines ?? d.ConsolidatedLines, NeverFlyGroups ?? d.NeverFlyGroups, NeverFlyWord ?? d.NeverFlyWord, GrossFactor ?? d.GrossFactor,
            NeverFlyDensity ?? d.NeverFlyDensity, ConsolidatedDensity ?? d.ConsolidatedDensity, OtherDensity ?? d.OtherDensity,
            MaxAirKg ?? d.MaxAirKg, NeverFlyDigits ?? d.NeverFlyDigits);
    }
}

/// <summary>
/// [safety]: the safety stock's scale, its service levels, and the formula each demand type takes
/// ([safety.methods_by_type], which replaces the default whole: an empty one leaves each type its own), and the target
/// service levels by class ([safety.service_levels], <see cref="ServiceMatrix"/>), in place of those between the least and the most.
/// </summary>
public sealed record SafetyConfig(
    double? Scale, double? MinServiceLevel, double? MaxServiceLevel, IReadOnlyDictionary<string, string>? MethodsByType, double? SourceWait = null, ServiceMatrix? Matrix = null)
{
    public SafetyParams ToParams()
    {
        SafetyParams d = new();
        SafetyParams p = d with
        {
            Scale = Scale ?? d.Scale,
            MinServiceLevel = MinServiceLevel ?? d.MinServiceLevel,
            MaxServiceLevel = MaxServiceLevel ?? d.MaxServiceLevel,
            SourceWait = SourceWait ?? d.SourceWait,
            MethodsByType = MethodsByType ?? d.MethodsByType,
            Matrix = Matrix?.Checked(),
        };
        if (!(p.SourceWait is >= 0 and <= 1)) throw new InvalidDataException($"safety.source_wait is a share of the source's lead time, 0 to 1, not {p.SourceWait}.");
        if (p.Scale <= 0) throw new InvalidDataException($"safety.scale must be above 0, not {p.Scale}.");
        if (!(p.MinServiceLevel > 0 && p.MinServiceLevel <= p.MaxServiceLevel && p.MaxServiceLevel < 1))
            throw new InvalidDataException($"The service levels must satisfy 0 < min ≤ max < 1, not {p.MinServiceLevel} and {p.MaxServiceLevel}.");
        string[] unknown = [.. p.MethodsByType.SelectMany(m => new[] { m.Key, m.Value }).Where(n => !SafetyStock.Formulas.Contains(n)).Distinct()];
        if (unknown.Length > 0)
            throw new InvalidDataException(
                $"safety.methods_by_type names {string.Join(", ", unknown.Select(n => $"\"{n}\""))}; the types with a formula: {string.Join(", ", SafetyStock.Formulas.Select(n => $"\"{n}\""))}.");
        return p;
    }
}

/// <summary>
/// [forecast]: the planning horizon (<c>horizon_weeks</c>: the weeks forecast, MRP's projection and the inventory
/// plan) and the method each demand type is forecast by ([forecast.methods_by_type], which replaces the default
/// whole: an empty one leaves each type its own). Every step that forecasts takes it: forecast, safety, mrp,
/// consolidate, inventory. <c>demand_date</c>: the day an order line's demand counts on, "requested" (LRDTE, the default)
/// or "ordered" (LODTE); the classification, the forecast and the safety stock are all made of that history. The
/// <c>consumption_</c> keys: how the known orders consume the forecast (<see cref="ForecastConsumption"/>).
/// </summary>
public sealed record ForecastConfig(
    IReadOnlyDictionary<string, string>? MethodsByType, int? HorizonWeeks = null, string? DemandDate = null, int? ConsumeBackwardWeeks = null,
    int? ConsumeForwardWeeks = null, double? ConsumeOutlierShare = null)
{
    /// <summary>The day an order line's demand counts on; without demand_date, the day wanted.</summary>
    public DemandDate ToDemandDate() => DemandDate switch
    {
        "ordered" => QMS.Core.Demand.DemandDate.Ordered,
        null or "requested" => QMS.Core.Demand.DemandDate.Requested,
        _ => throw new InvalidDataException($"forecast.demand_date is \"{DemandDate}\": \"ordered\" (LODTE) or \"requested\" (LRDTE)."),
    };

    public ForecastParams ToParams()
    {
        ForecastParams d = new();
        if (HorizonWeeks is < 1) throw new InvalidDataException($"forecast.horizon_weeks is {HorizonWeeks}: the planning horizon is a week at least.");
        if (ConsumeBackwardWeeks is < 0 || ConsumeForwardWeeks is < 0)
            throw new InvalidDataException("forecast.consumption_backward_weeks and consumption_forward_weeks are zero weeks or more.");
        if (ConsumeOutlierShare is <= 0)
            throw new InvalidDataException($"forecast.consumption_outlier_share is {ConsumeOutlierShare}: a share above 0 (1 the whole week's forecast), or leave it out.");
        ForecastParams p = d with
        {
            MethodsByType = MethodsByType ?? d.MethodsByType, HorizonWeeks = HorizonWeeks ?? d.HorizonWeeks,
            ConsumeBackwardWeeks = ConsumeBackwardWeeks ?? d.ConsumeBackwardWeeks, ConsumeForwardWeeks = ConsumeForwardWeeks ?? d.ConsumeForwardWeeks,
            ConsumeOutlierShare = ConsumeOutlierShare ?? d.ConsumeOutlierShare,
        };
        string[] types = [.. p.MethodsByType.Keys.Where(n => !DemandForecast.Types.Contains(n))];
        string[] methods = [.. p.MethodsByType.Values.Where(n => !DemandForecast.Methods.Contains(n)).Distinct()];
        if (types.Length > 0 || methods.Length > 0)
            throw new InvalidDataException(
                $"forecast.methods_by_type names {string.Join(", ", types.Concat(methods).Select(n => $"\"{n}\""))}; "
                + $"the types: {string.Join(", ", DemandForecast.Types.Select(n => $"\"{n}\""))}; the methods: those and "
                + $"\"{DemandForecast.WeightedMean}\", \"{DemandForecast.Tsb}\".");
        return p;
    }
}

/// <summary>
/// [calendar]: the day a week begins on (<c>week_start</c>, monday to sunday). Plans are kept by partial week (a week cut
/// at a month's end) and shown by partial week, week or month as asked; the statistics stay weekly.
/// </summary>
public sealed record CalendarConfig(string? WeekStart)
{
    public CalendarSettings ToSettings()
    {
        CalendarSettings d = new();
        if (WeekStart is not string w) return d;
        // By name only: Enum.TryParse takes "3" too.
        DayOfWeek[] named = [.. Enum.GetValues<DayOfWeek>().Where(day => string.Equals(day.ToString(), w, StringComparison.OrdinalIgnoreCase))];
        if (named.Length == 0) throw new InvalidDataException($"calendar.week_start is \"{w}\": a day of the week, \"monday\" to \"sunday\".");
        return d with { WeekStart = named[0] };
    }
}

/// <summary>
/// [mrp]: how MRP rounds an order: up to the MOQ (and at least <c>min_moq</c>) or not, to the lot size or not (the
/// nearest multiple, or the next with <c>round_up_to_lots</c>), and the share of the safety stock a bridge flies up to
/// (<c>bridge_to</c>). mrp, consolidate and fcl take it.
/// </summary>
public sealed record MrpConfig(bool? UseMoq, int? MinMoq, bool? UseLots, bool? RoundUpToLots, bool? RoundUpPieces = null, double? BridgeTo = null, double? OverstockQuantile = null)
{
    public MrpParams ToParams()
    {
        MrpParams d = new();
        MrpParams p = d with
        {
            UseMoq = UseMoq ?? d.UseMoq, MinMoq = MinMoq ?? d.MinMoq, UseLots = UseLots ?? d.UseLots, RoundUpToLots = RoundUpToLots ?? d.RoundUpToLots,
            RoundUpPieces = RoundUpPieces ?? d.RoundUpPieces, BridgeTo = BridgeTo ?? d.BridgeTo, OverstockQuantile = OverstockQuantile ?? d.OverstockQuantile,
        };
        if (p.MinMoq < 1) throw new InvalidDataException($"mrp.min_moq must be 1 at least, not {p.MinMoq}.");
        if (p.BridgeTo is < 0 or > 1 || double.IsNaN(p.BridgeTo)) throw new InvalidDataException($"mrp.bridge_to is a share of the safety stock, 0 to 1, not {p.BridgeTo}.");
        if (p.OverstockQuantile is <= 0.5 or >= 1 || double.IsNaN(p.OverstockQuantile))
            throw new InvalidDataException($"mrp.overstock_quantile is a quantile above the median and below 1, not {p.OverstockQuantile}.");
        return p;
    }
}

/// <summary>
/// [rtf]: what the return to forecast counts as committed: with <c>planned</c> (the default), the orders MRP plans now
/// and those a later run places in time; without, only stock on hand and the open PO lines. mrp takes it.
/// </summary>
public sealed record RtfConfig(bool? Planned)
{
    public RtfParams ToParams() => new(Planned ?? new RtfParams().Planned);
}

/// <summary>[netting]: the order supply serves the classes of demand in, where it is short (<c>priority</c>: each class once). mrp takes it.</summary>
public sealed record NettingConfig(IReadOnlyList<string>? Priority)
{
    public NettingParams ToParams()
    {
        if (Priority == null) return new();
        if (!Priority.Order(StringComparer.Ordinal).SequenceEqual(QMS.Core.Demand.Netting.Classes.Order(StringComparer.Ordinal)))
            throw new InvalidDataException($"netting.priority names each class of demand once ({string.Join(", ", QMS.Core.Demand.Netting.Classes)}), not {string.Join(", ", Priority)}.");
        return new() { Priority = Priority };
    }
}

/// <summary>[demand_priority]: the keys demand within the lead time is served by where supply falls short (<see cref="DemandPriorityParams"/>).</summary>
public sealed record DemandPriorityConfig(IReadOnlyList<string>? Sequence)
{
    public DemandPriorityParams ToParams() => (Sequence == null ? new DemandPriorityParams() : new() { Sequence = Sequence }).Checked();
}

/// <summary>[holding]: what stock costs to hold.</summary>
public sealed record HoldingConfig(double? StoragePerM3Week, double? CapitalPerYear, int? MaxEarlyWeeks)
{
    public Holding ToHolding()
    {
        Holding defaults = new();
        return new(StoragePerM3Week ?? defaults.StoragePerM3Week, CapitalPerYear ?? defaults.CapitalPerYear, MaxEarlyWeeks ?? defaults.MaxEarlyWeeks);
    }
}

/// <summary>
/// QMS's settings, from a TOML file: qms.toml, kept out of git (it names vendors); qms.sample.toml shows every key. A
/// command's option wins over the file, the file over the code's default. A section or key the file does not know is an
/// error, so that a typo is not quietly ignored.
/// </summary>
public sealed record QmsConfig(ConsolidationConfig? Consolidation, HoldingConfig? Holding, string? Source, CargoConfig? Cargo = null, SafetyConfig? Safety = null,
    ForecastConfig? Forecast = null, MrpConfig? Mrp = null, LakeConfig? Lake = null, CalendarConfig? Calendar = null, OverridesConfig? Overrides = null,
    RtfConfig? Rtf = null, NettingConfig? Netting = null, WarehouseConfig? Warehouse = null, DemandPriorityConfig? DemandPriority = null)
{
    /// <summary>What a setting that has gone says: prices are the freight tariffs', kept in the planners' file.</summary>
    private const string Moved = "Prices are kept in the freight tariffs (Input, Freight tariffs, or /api/freight), not in the settings";

    /// <summary>The planners' file, its path taken from the settings file's directory; none without [overrides].</summary>
    public string? OverridesPath =>
        Overrides?.Path is string path ? System.IO.Path.Combine(string.IsNullOrEmpty(Source) ? "" : System.IO.Path.GetDirectoryName(Source) ?? "", path) : null;

    /// <summary>The warehouse's database, its path taken from the settings file's directory; none without [warehouse].</summary>
    public string? WarehousePath =>
        Warehouse?.Path is string path ? System.IO.Path.Combine(string.IsNullOrEmpty(Source) ? "" : System.IO.Path.GetDirectoryName(Source) ?? "", path) : null;

    /// <summary>How the plan's calendar is cut; without [calendar], weeks from Monday.</summary>
    public CalendarSettings CalendarSettings => Calendar?.ToSettings() ?? new();

    /// <summary>The lake the plans are kept in, its path taken from the settings file's directory; none without [lake].</summary>
    public PlanLake? PlanLake =>
        Lake?.Path is string path
            ? new(System.IO.Path.Combine(string.IsNullOrEmpty(Source) ? "" : System.IO.Path.GetDirectoryName(Source) ?? "", path), Lake.Review ?? false)
            : null;

    /// <summary>MRP's settings of the file; without [mrp], the code's defaults.</summary>
    public MrpParams MrpParams => Mrp?.ToParams() ?? new();

    /// <summary>The netting's settings of the file; without [netting], the code's defaults.</summary>
    /// <summary>
    /// The netting's settings of the file (without [netting], the code's defaults), with the Demand Priority module's
    /// ([demand_priority]) and the customer types' ranks the planners keep in their file (none where the settings name none).
    /// </summary>
    public NettingParams NettingParams => (Netting?.ToParams() ?? new()) with
    {
        Demand = (DemandPriority?.ToParams() ?? new()) with
        {
            CustomerRanks = OverridesPath is string path && File.Exists(path) ? new Decisions.CustomerTypeRanks(path).Ranks() : [],
        },
    };

    /// <summary>The return to forecast's settings of the file; without [rtf], the code's defaults.</summary>
    public RtfParams RtfParams => Rtf?.ToParams() ?? new();

    /// <summary>The forecast's settings of the file; without [forecast], the code's defaults.</summary>
    public ForecastParams ForecastParams => Forecast?.ToParams() ?? new();

    /// <summary>The day an order line's demand counts on ([forecast] demand_date); the day wanted by default.</summary>
    public DemandDate DemandDate => Forecast?.ToDemandDate() ?? QMS.Core.Demand.DemandDate.Requested;

    /// <summary>
    /// The safety stock's settings of the file (without [safety], the code's defaults), with the calibration factors a
    /// manager adopted, kept in the planners' file (<see cref="SafetyCalibrations"/>): none where the settings name none.
    /// </summary>
    public SafetyParams SafetyParams => (Safety?.ToParams() ?? new()) with { Calibration = OverridesPath is string path && File.Exists(path) ? new SafetyCalibrations(path).Factors() : [] };

    /// <summary>The cargo rules of the file; without [cargo], nothing is consolidated and nothing barred from flying.</summary>
    public CargoRules CargoRules => Cargo?.ToRules() ?? QMS.Core.Fcl.CargoRules.None;

    public const string DefaultFile = "qms.toml";

    public static readonly QmsConfig Empty = new(null, null, null);

    /// <summary>The file given, which must exist; else qms.toml in the working directory if it is there; else none.</summary>
    public static QmsConfig Find(FileInfo? given)
    {
        if (given != null)
            return given.Exists ? Load(given.FullName) : throw new FileNotFoundException($"No settings file {given.FullName}.", given.FullName);
        return File.Exists(DefaultFile) ? Load(Path.GetFullPath(DefaultFile)) : Empty;
    }

    public static QmsConfig Load(string path) => Parse(File.ReadAllText(path), path);

    public static QmsConfig Parse(string text, string source = "")
    {
        TomlTable root = TomlSerializer.Deserialize<TomlTable>(text) ?? new TomlTable();
        if (root.ContainsKey("network"))
            throw new InvalidDataException($"[[network.trucks]] is no longer a setting. {Moved}: enter the trucks as Truck units from any warehouse.");
        Known(root, "", "consolidation", "holding", "cargo", "safety", "forecast", "mrp", "netting", "rtf", "lake", "calendar", "overrides", "warehouse", "demand_priority");
        ConsolidationConfig? consolidation = null;
        if (Table(root, "consolidation") is TomlTable c)
        {
            if (c.ContainsKey("container_price"))
                throw new InvalidDataException($"consolidation.container_price is no longer a setting. {Moved}: enter the container as a Vessel unit from any vendor to the port.");
            if (c.ContainsKey("domestic"))
                throw new InvalidDataException($"consolidation.domestic is no longer a setting. {Moved}: enter the charges at the port as Vessel charges at port {Freight.FreightNode.SharedPort.Code}.");
            Known(c, "consolidation.", "hub", "horizon", "safety_scale", "max_wait", "stuck_days");
            consolidation = new(
                Text(c, "hub"), Whole(c, "horizon"), Number(c, "safety_scale"), Whole(c, "max_wait"), Whole(c, "stuck_days"));
            if (consolidation.MaxWait < 0) throw new InvalidDataException($"consolidation.max_wait is weeks, 0 or more, not {consolidation.MaxWait}.");
            if (consolidation.StuckDays < 0) throw new InvalidDataException($"consolidation.stuck_days is days, 0 or more, not {consolidation.StuckDays}.");
        }
        HoldingConfig? holding = null;
        if (Table(root, "holding") is TomlTable h)
        {
            Known(h, "holding.", "storage_per_m3_week", "capital_per_year", "max_early_weeks");
            holding = new(Number(h, "storage_per_m3_week"), Number(h, "capital_per_year"), Whole(h, "max_early_weeks"));
        }
        CargoConfig? cargo = null;
        if (Table(root, "cargo") is TomlTable g)
        {
            Known(g, "cargo.", "consolidated_lines", "never_fly_groups", "never_fly_word", "gross_factor", "never_fly_density", "consolidated_density", "other_density", "max_air_kg", "never_fly_digits");
            cargo = new(
                Texts(g, "consolidated_lines"), Texts(g, "never_fly_groups"), Text(g, "never_fly_word"), Number(g, "gross_factor"), Number(g, "never_fly_density"),
                Number(g, "consolidated_density"), Number(g, "other_density"), Number(g, "max_air_kg"), Whole(g, "never_fly_digits"));
            if (cargo.NeverFlyDigits < 1) throw new InvalidDataException($"cargo.never_fly_digits is how many digits an item number has, 1 or more, not {cargo.NeverFlyDigits}.");
        }
        SafetyConfig? safety = null;
        if (Table(root, "safety") is TomlTable f)
        {
            Known(f, "safety.", "scale", "min_service_level", "max_service_level", "source_wait", "methods_by_type", "service_levels");
            IReadOnlyDictionary<string, string>? methods = null;
            if (Table(f, "methods_by_type") is TomlTable m) methods = Methods(m, "safety");
            ServiceMatrix? matrix = null;
            if (Table(f, "service_levels") is TomlTable sl)
            {
                Known(sl, "safety.service_levels.", "x_quantile", "y_quantile", "a_share", "b_share", "a", "b", "c");
                string[] missing = [.. new[] { "x_quantile", "y_quantile", "a_share", "b_share", "a", "b", "c" }.Where(k => !sl.ContainsKey(k))];
                if (missing.Length > 0) throw new InvalidDataException($"[safety.service_levels] needs {string.Join(", ", missing)}.");
                matrix = new(Number(sl, "x_quantile")!.Value, Number(sl, "y_quantile")!.Value, Number(sl, "a_share")!.Value, Number(sl, "b_share")!.Value,
                    Numbers(sl, "a")!, Numbers(sl, "b")!, Numbers(sl, "c")!);
            }
            safety = new(Number(f, "scale"), Number(f, "min_service_level"), Number(f, "max_service_level"), methods, Number(f, "source_wait"), matrix);
            safety.ToParams(); // checked as the file is read
        }
        ForecastConfig? forecast = null;
        if (Table(root, "forecast") is TomlTable fc)
        {
            Known(fc, "forecast.", "methods_by_type", "horizon_weeks", "demand_date", "consumption_backward_weeks", "consumption_forward_weeks", "consumption_outlier_share");
            forecast = new(
                Table(fc, "methods_by_type") is TomlTable m ? Methods(m, "forecast") : null, Whole(fc, "horizon_weeks"), Text(fc, "demand_date"),
                Whole(fc, "consumption_backward_weeks"), Whole(fc, "consumption_forward_weeks"), Number(fc, "consumption_outlier_share"));
            forecast.ToParams(); // checked as the file is read
            forecast.ToDemandDate();
        }
        MrpConfig? mrp = null;
        if (Table(root, "mrp") is TomlTable r)
        {
            Known(r, "mrp.", "use_moq", "min_moq", "use_lots", "round_up_to_lots", "round_up_pieces", "bridge_to", "overstock_quantile");
            mrp = new(Flag(r, "use_moq"), Whole(r, "min_moq"), Flag(r, "use_lots"), Flag(r, "round_up_to_lots"), Flag(r, "round_up_pieces"), Number(r, "bridge_to"), Number(r, "overstock_quantile"));
            mrp.ToParams(); // checked as the file is read
        }
        NettingConfig? netting = null;
        if (Table(root, "netting") is TomlTable nt)
        {
            Known(nt, "netting.", "priority");
            netting = new(Texts(nt, "priority"));
            netting.ToParams(); // checked as the file is read
        }
        DemandPriorityConfig? priority = null;
        if (Table(root, "demand_priority") is TomlTable dp)
        {
            Known(dp, "demand_priority.", "sequence");
            priority = new(Texts(dp, "sequence"));
            priority.ToParams(); // checked as the file is read
        }
        RtfConfig? rtf = null;
        if (Table(root, "rtf") is TomlTable rt)
        {
            Known(rt, "rtf.", "planned");
            rtf = new(Flag(rt, "planned"));
        }
        LakeConfig? lake = null;
        if (Table(root, "lake") is TomlTable l)
        {
            Known(l, "lake.", "path", "review");
            lake = new(Text(l, "path"), Flag(l, "review"));
        }
        OverridesConfig? overrides = null;
        if (Table(root, "overrides") is TomlTable ov)
        {
            Known(ov, "overrides.", "path");
            overrides = new(Text(ov, "path"));
        }
        WarehouseConfig? warehouse = null;
        if (Table(root, "warehouse") is TomlTable wh)
        {
            Known(wh, "warehouse.", "path");
            warehouse = new(Text(wh, "path"));
        }
        CalendarConfig? calendar = null;
        if (Table(root, "calendar") is TomlTable cl)
        {
            Known(cl, "calendar.", "week_start");
            calendar = new(Text(cl, "week_start"));
            calendar.ToSettings(); // checked as the file is read
        }
        int planning = forecast?.ToParams().HorizonWeeks ?? ForecastParams.DefaultHorizonWeeks;
        if (consolidation?.Horizon > planning)
            throw new InvalidDataException(
                $"consolidation.horizon is {consolidation.Horizon} weeks, past the planning horizon of {planning} (forecast.horizon_weeks): consolidation plans within it.");
        return new(consolidation, holding, source, cargo, safety, forecast, mrp, lake, calendar, overrides, rtf, netting, warehouse, priority);
    }

    /// <summary>The consolidation's settings: <paramref name="hub"/> and the rest where given, else the file's, else the defaults.</summary>
    public ConsolidationSettings ConsolidationSettings(string? hub = null, int? horizon = null, double? safetyScale = null)
    {
        ConsolidationSettings defaults = new();
        return new(
            hub ?? Consolidation?.Hub, defaults.Domestic,
            horizon ?? Consolidation?.Horizon ?? defaults.Horizon, Holding?.ToHolding(), safetyScale ?? Consolidation?.SafetyScale ?? defaults.SafetyScale,
            CargoRules, ForecastParams, MrpParams, Consolidation?.MaxWait ?? defaults.MaxWait, Consolidation?.StuckDays ?? defaults.StuckDays);
    }

    private static Dictionary<string, string> Methods(TomlTable table, string section) =>
        table.ToDictionary(x => x.Key, x => x.Value as string ?? throw new InvalidDataException($"{section}.methods_by_type.\"{x.Key}\" must be text."));

    private static void Known(TomlTable table, string prefix, params string[] keys)
    {
        string[] unknown = [.. table.Keys.Where(k => !keys.Contains(k))];
        if (unknown.Length > 0)
            throw new InvalidDataException($"Unknown setting{(unknown.Length > 1 ? "s" : "")} {string.Join(", ", unknown.Select(k => prefix + k))}; known: {string.Join(", ", keys.Select(k => prefix + k))}.");
    }

    private static TomlTable? Table(TomlTable table, string key) =>
        !table.TryGetValue(key, out object? value) ? null : value as TomlTable ?? throw new InvalidDataException($"[{key}] must be a section.");

    private static string? Text(TomlTable table, string key) =>
        !table.TryGetValue(key, out object? value) ? null : value as string ?? throw new InvalidDataException($"{key} must be text.");

    private static IReadOnlyList<string>? Texts(TomlTable table, string key) =>
        !table.TryGetValue(key, out object? value) ? null
        : value is TomlArray array && array.All(x => x is string) ? [.. array.Cast<string>()]
        : throw new InvalidDataException($"{key} must be a list of texts.");

    private static IReadOnlyList<double>? Numbers(TomlTable table, string key) =>
        !table.TryGetValue(key, out object? value) ? null
        : value is TomlArray array && array.All(x => x is long or double) ? [.. array.Select(x => x is long l ? l : (double)x!)]
        : throw new InvalidDataException($"{key} must be a list of numbers.");

    private static double? Number(TomlTable table, string key) =>
        !table.TryGetValue(key, out object? value) ? null
        : value switch
        {
            long l => l,
            double d => d,
            _ => throw new InvalidDataException($"{key} must be a number, not {Convert.ToString(value, CultureInfo.InvariantCulture)}."),
        };

    private static bool? Flag(TomlTable table, string key) =>
        !table.TryGetValue(key, out object? value) ? null : value is bool b ? b : throw new InvalidDataException($"{key} must be true or false.");

    private static int? Whole(TomlTable table, string key) =>
        !table.TryGetValue(key, out object? value) ? null : value is long l ? (int)l : throw new InvalidDataException($"{key} must be a whole number.");
}
