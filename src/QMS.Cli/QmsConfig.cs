using System.Globalization;
using QMS.Core.Fcl;
using Tomlyn;
using Tomlyn.Model;

namespace QMS.Cli;

/// <summary>[consolidation]: how `qms consolidate` (and `run` after mrp) consolidates; a key left out takes the code's default.</summary>
public sealed record ConsolidationConfig(string? Hub, double? BoxPrice, double? Domestic, int? Horizon, double? SafetyScale);

/// <summary>[cargo]: which goods are consolidated and which may never fly, the packing factor and the densities.</summary>
public sealed record CargoConfig(
    IReadOnlyList<string>? ConsolidatedLines, IReadOnlyList<string>? NeverFlyGroups, string? NeverFlyWord, double? GrossFactor, double? NeverFlyDensity,
    double? ConsolidatedDensity, double? OtherDensity)
{
    public CargoRules ToRules()
    {
        CargoRules d = CargoRules.None;
        return new(
            ConsolidatedLines ?? d.ConsolidatedLines, NeverFlyGroups ?? d.NeverFlyGroups, NeverFlyWord ?? d.NeverFlyWord, GrossFactor ?? d.GrossFactor,
            NeverFlyDensity ?? d.NeverFlyDensity, ConsolidatedDensity ?? d.ConsolidatedDensity, OtherDensity ?? d.OtherDensity);
    }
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
public sealed record QmsConfig(ConsolidationConfig? Consolidation, HoldingConfig? Holding, string? Source, CargoConfig? Cargo = null)
{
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
        Known(root, "", "consolidation", "holding", "cargo");
        ConsolidationConfig? consolidation = null;
        if (Table(root, "consolidation") is TomlTable c)
        {
            Known(c, "consolidation.", "hub", "box_price", "domestic", "horizon", "safety_scale");
            consolidation = new(Text(c, "hub"), Number(c, "box_price"), Number(c, "domestic"), Whole(c, "horizon"), Number(c, "safety_scale"));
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
            Known(g, "cargo.", "consolidated_lines", "never_fly_groups", "never_fly_word", "gross_factor", "never_fly_density", "consolidated_density", "other_density");
            cargo = new(
                Texts(g, "consolidated_lines"), Texts(g, "never_fly_groups"), Text(g, "never_fly_word"), Number(g, "gross_factor"), Number(g, "never_fly_density"),
                Number(g, "consolidated_density"), Number(g, "other_density"));
        }
        return new(consolidation, holding, source, cargo);
    }

    /// <summary>The consolidation's settings: <paramref name="hub"/> and the rest where given, else the file's, else the defaults.</summary>
    public ConsolidationSettings ConsolidationSettings(string? hub = null, double? boxPrice = null, double? domestic = null, int? horizon = null, double? safetyScale = null)
    {
        ConsolidationSettings defaults = new();
        return new(
            hub ?? Consolidation?.Hub, boxPrice ?? Consolidation?.BoxPrice, domestic ?? Consolidation?.Domestic ?? defaults.Domestic,
            horizon ?? Consolidation?.Horizon ?? defaults.Horizon, Holding?.ToHolding(), safetyScale ?? Consolidation?.SafetyScale ?? defaults.SafetyScale,
            CargoRules);
    }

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

    private static double? Number(TomlTable table, string key) =>
        !table.TryGetValue(key, out object? value) ? null
        : value switch
        {
            long l => l,
            double d => d,
            _ => throw new InvalidDataException($"{key} must be a number, not {Convert.ToString(value, CultureInfo.InvariantCulture)}."),
        };

    private static int? Whole(TomlTable table, string key) =>
        !table.TryGetValue(key, out object? value) ? null : value is long l ? (int)l : throw new InvalidDataException($"{key} must be a whole number.");
}
