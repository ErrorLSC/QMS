using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Network;
using QMS.Core.Storage;

namespace QMS.Core.Runs;

/// <summary>A parameter: as the plan shown took it, as the next run will, and as it is without a setting. Values as <see cref="PlanParameters.Say"/> says them.</summary>
/// <param name="Plan">Null where the plan kept none: made before parameters were kept, or without the step that takes it.</param>
/// <param name="Differing">Its steps did not all take the same, as some were run again by themselves: each with its value; else null.</param>
/// <param name="Current">By the settings file; null where that cannot be read.</param>
public sealed record ParameterRow(
    string Name, string Group, string Label, string Meaning, IReadOnlyList<string> Steps, bool Fixed, string? Plan, string? Differing, string? Current, string Default)
{
    /// <summary>The next run will take another value than the plan did.</summary>
    public bool Changed => Plan != null && Current != null && Plan != Current;
}

/// <summary>The parameters of the published plan of <paramref name="Day"/>.</summary>
/// <param name="Recorded">Whether that plan kept its parameters.</param>
/// <param name="Refusal">Why the settings file could not be read.</param>
public sealed record ParameterBook(DateOnly? Day, bool Recorded, IReadOnlyList<ParameterRow> Rows, string? Refusal);

/// <summary>A vendor's sea charges as the plan took them, and the weight above which a container costs less than LCL (null: it never does).</summary>
public sealed record SeaCharge(LaneRow Lane, double? BreakEvenKg);

/// <summary>What containers and trucks are loaded by: the parameters of both, the vendors' sea charges, the trucks and the lanes between the warehouses.</summary>
/// <param name="Trucks">The trucks of the plan's freight tariffs; where it had none, the common sizes at estimated prices (<paramref name="TrucksAssumed"/>).</param>
/// <param name="Charges">What each lane of the plan was charged by; null where the plan kept no record of its tariffs.</param>
public sealed record LoadingRules(DateOnly? Day, bool Recorded, IReadOnlyList<ParameterRow> Parameters, IReadOnlyList<SeaCharge> Sea, IReadOnlyList<TruckType> Trucks, IReadOnlyList<SupplyLane> Lanes,
    IReadOnlyList<Freight.LaneCharge>? Charges = null, bool TrucksAssumed = false)
{
    /// <summary>A parameter's value: the plan's, or where it kept none the settings'.</summary>
    public string Value(string name) => Parameters.First(p => p.Name == name) is var p ? p.Plan ?? p.Current ?? p.Default : "";
}

/// <summary>Where the numbers come from: the parameters of the plan in force, for everyone to read. They are changed in the settings file.</summary>
public sealed class ParameterDesk(PlanLake lake, RunSettings settings)
{
    private QmsConfig? Settings(out string? refusal)
    {
        refusal = null;
        try { return settings.Config(); }
        catch (Exception e) when (e is InvalidOperationException or InvalidDataException or ArgumentException) { refusal = e.Message; return null; }
        catch (Tomlyn.TomlException) { refusal = "The settings file cannot be read."; return null; }
    }

    /// <summary>What the published plan of a day kept; empty where it kept none.</summary>
    private List<PlanParameter> Kept(DateOnly? day)
    {
        if (day is not DateOnly d || !lake.Has(PlanParameters.Name) || lake.LatestDay(PlanParameters.Name, d, PlanLake.Main) != d) return [];
        using DataFrame rows = lake.ReadDay(PlanParameters.Name, d, PlanLake.Main);
        return PlanParameters.Kept(rows);
    }

    /// <summary>The parameters of the newest published plan beside those of the settings.</summary>
    public ParameterBook Open()
    {
        DateOnly? day = Scenarios.ScenarioLake.BaseDay(lake);
        ILookup<string, PlanParameter> kept = Kept(day).ToLookup(p => p.Name);
        QmsConfig? file = Settings(out string? refusal);
        return new(day, kept.Count > 0, [.. PlanParameters.All.Select(p =>
        {
            string[] values = [.. kept[p.Name].Select(k => k.Value).Distinct()];
            return new ParameterRow(p.Name, p.Group, p.Label, p.Meaning, p.Steps, p.Fixed,
                values.Length == 0 ? null : string.Join(" / ", values.Select(v => PlanParameters.Say(p, v))),
                values.Length < 2 ? null : string.Join("; ", kept[p.Name].Select(k => $"{k.Step}: {PlanParameters.Say(p, k.Value)}")),
                file == null ? null : PlanParameters.Say(p, p.Of(file)), PlanParameters.Say(p, p.Of(QmsConfig.Empty)));
        })], refusal);
    }

    /// <summary>What the containers and trucks of the newest published plan were loaded by.</summary>
    public LoadingRules Loading()
    {
        ParameterBook book = Open();
        List<LaneRow> sea = [];
        if (book.Day is DateOnly day && lake.Has(Fcl.Loading.Lanes) && lake.LatestDay(Fcl.Loading.Lanes, day, PlanLake.Main) == day)
        {
            using DataFrame rows = lake.ReadDay(Fcl.Loading.Lanes, day, PlanLake.Main);
            sea = rows.AsQueryable<LaneRow>().OrderBy(l => l.VendorCode).ToList();
        }
        List<TruckType> trucks = [];
        if (book.Day is DateOnly kept && lake.Has(Freight.FreightUse.Name) && lake.LatestDay(Freight.FreightUse.Name, kept, PlanLake.Main) == kept)
        {
            using DataFrame rows = lake.ReadDay(Freight.FreightUse.Name, kept, PlanLake.Main);
            trucks = [.. Freight.FreightUse.Book(rows.AsQueryable<Freight.FreightTariffRow>().ToList()).Units.Where(u => u.Mode == Freight.FreightModes.Truck)
                .DistinctBy(u => u.Unit).OrderBy(u => u.Price).Select(u => new TruckType(u.Unit, u.Kg, u.Litres, u.LengthM ?? 0, u.Price))];
        }
        List<SupplyLane> lanes = [];
        if (lake.Has(SupplyLanes.Table))
        {
            using DataFrame rows = new LakeWarehouse(lake).Read(SupplyLanes.Table, SupplyLane.Columns);
            lanes = rows.AsQueryable<SupplyLane>().Where(l => l.IS_ACTIVE == "Y").OrderBy(l => l.FromWarehouse).ThenBy(l => l.ToWarehouse).ToList();
        }
        return new(book.Day, book.Recorded, [.. book.Rows.Where(p => p.Group is "Holding cost" or "Container loading" or "Truck loading")],
            [.. sea.Select(l => new SeaCharge(l, BreakEven(l.ToLane())))], trucks.Count > 0 ? trucks : TruckType.Common, lanes,
            book.Day is DateOnly day2 ? Freight.FreightUse.Of(lake, day2) : null, trucks.Count == 0);
    }

    /// <summary>The weight, by revenue, from which one container, of any of the lane's types, costs less than LCL; null where none does within its payload.</summary>
    public static double? BreakEven(Lane lane)
    {
        double From(ContainerType c)
        {
            if (c.Price <= lane.LclBase) return 0;
            double kg = lane.LclPerTon <= 0 ? double.PositiveInfinity : (c.Price - lane.LclBase) / lane.LclPerTon * 1000;
            return kg <= c.Kg ? kg : double.PositiveInfinity;
        }
        double least = lane.Containers.Min(From);
        return double.IsFinite(least) ? least : null;
    }
}
