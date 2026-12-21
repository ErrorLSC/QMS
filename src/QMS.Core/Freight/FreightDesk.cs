using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;

namespace QMS.Core.Freight;

/// <summary>
/// The freight tariffs, kept by a manager, entered by hand or imported from a file, for the pages and the API alike: who
/// asks is checked here. What planning takes of them so far is <see cref="Used"/>; the rest is kept for the planning still to come.
/// </summary>
public sealed class FreightDesk(FreightTariffs tariffs, Storage.PlanLake? lake = null)
{
    /// <summary>The tariffs of every period: for everyone, so that they know what the plans are costed by.</summary>
    public FreightBook Book() => tariffs.Now();

    /// <summary>
    /// What each lane of the newest published plan was charged by, and that plan's day; no lanes where none was published,
    /// null ones where that plan kept no record of its tariffs.
    /// </summary>
    public (DateOnly? Day, List<LaneCharge>? Lanes) Planned()
    {
        if (lake == null || lake.PublishedDays(Demand.MrpTable.Name) is not [DateOnly day, ..]) return (null, []);
        return (day, FreightUse.Of(lake, day));
    }

    public string? Set(Person by, FreightRate rate) => Save(by, [rate with { Source = FreightSources.Entered }], []);

    public string? Set(Person by, FreightUnit unit) => Save(by, [], [unit with { Source = FreightSources.Entered }]);

    /// <summary>Sets every tariff of a file another system made, or none; each is marked imported.</summary>
    /// <returns>How many rates and units were set, or why none was.</returns>
    public (int Rates, int Units, string? Refusal) Import(Person by, byte[] file, string name)
    {
        if (by.Lacks(Right.Freight) is string no) return (0, 0, no);
        List<FreightRate> rates;
        List<FreightUnit> units;
        try { (rates, units) = FreightFile.Read(file, name); }
        catch (ArgumentException e) { return (0, 0, e.Message); }
        string? refusal = Save(by, [.. rates.Select(r => r with { Source = FreightSources.Imported })], [.. units.Select(u => u with { Source = FreightSources.Imported })]);
        return refusal == null ? (rates.Count, units.Count, null) : (0, 0, refusal);
    }

    public string? RemoveRate(Person by, string mode, FreightNode from, FreightNode to, DateOnly? validFrom = null)
    {
        if (by.Lacks(Right.Freight) is string no) return no;
        (from, to) = (Node(from), Node(to));
        if (tariffs.Now().Rates.All(r => (r.Mode, r.From, r.To, r.ValidFrom) != (mode, from, to, validFrom))) return $"No {mode} rate exists from {from} to {to}{Since(validFrom)}.";
        tariffs.RemoveRate(mode, from, to, validFrom, by.Login);
        return null;
    }

    public string? RemoveUnit(Person by, string mode, FreightNode from, FreightNode to, string unit, DateOnly? validFrom = null)
    {
        if (by.Lacks(Right.Freight) is string no) return no;
        (from, to, unit) = (Node(from), Node(to), unit?.Trim() ?? "");
        if (tariffs.Now().Units.All(u => (u.Mode, u.From, u.To, u.Unit, u.ValidFrom) != (mode, from, to, unit, validFrom))) return $"No {mode} unit {unit} exists from {from} to {to}{Since(validFrom)}.";
        tariffs.RemoveUnit(mode, from, to, unit, validFrom, by.Login);
        return null;
    }

    /// <summary>What planning takes a tariff of this lane for so far; null where it does not yet.</summary>
    public static string? Used(string mode, FreightNode from, FreightNode to, bool unit) => (mode, from.Kind, to.Kind, unit) switch
    {
        (FreightModes.Vessel, FreightNode.Vendor, FreightNode.Port, false) when to == FreightNode.SharedPort => "LCL charges of the vendor's sailings",
        (FreightModes.Vessel, FreightNode.Vendor, FreightNode.Port, true) when to == FreightNode.SharedPort => "A container type of the vendor's sailings",
        (FreightModes.Truck, FreightNode.Warehouse, FreightNode.Warehouse, true) => "Trucks between warehouses",
        (FreightModes.Courier, FreightNode.Warehouse, FreightNode.Warehouse, false) => "Parcels between warehouses",
        _ => null,
    };

    /// <summary>Checks them, each against the others and those kept, then sets them all; else why not, naming the first wrong.</summary>
    private string? Save(Person by, List<FreightRate> rates, List<FreightUnit> units)
    {
        if (by.Lacks(Right.Freight) is string no) return no;
        rates = [.. rates.Select(r => r with { Mode = r.Mode?.Trim() ?? "", From = Node(r.From), To = Node(r.To) })];
        units = [.. units.Select(u => u with { Mode = u.Mode?.Trim() ?? "", From = Node(u.From), To = Node(u.To), Unit = u.Unit?.Trim() ?? "" })];
        if (Unknown([.. rates.SelectMany(r => new[] { r.From, r.To }), .. units.SelectMany(u => new[] { u.From, u.To })]) is string unknown) return unknown;
        FreightBook kept = tariffs.Now();
        for (int i = 0; i < rates.Count; i++)
            if ((Wrong(rates[i]) ?? Overlap(rates[i], [.. kept.Rates, .. rates.Take(i)], r => (r.Mode, r.From, r.To), r => (r.ValidFrom, r.ValidTo), $"{rates[i].Mode} rate"))
                is string wrong)
                return Named(rates.Count + units.Count, $"{rates[i].Mode} rate from {rates[i].From} to {rates[i].To}", wrong);
        for (int i = 0; i < units.Count; i++)
            if ((Wrong(units[i]) ?? Overlap(units[i], [.. kept.Units, .. units.Take(i)], u => (u.Mode, u.From, u.To, u.Unit), u => (u.ValidFrom, u.ValidTo), $"{units[i].Mode} unit {units[i].Unit}")) is string wrong)
                return Named(rates.Count + units.Count, $"{units[i].Mode} unit {units[i].Unit} from {units[i].From} to {units[i].To}", wrong);
        tariffs.SetAll(rates, units, by.Login);
        return null;
    }

    private sealed record Coded(string VendorCode, string? GlobalCode);

    /// <summary>
    /// The first vendor named that the vendor master of the latest import does not know, and why; null where all are known,
    /// or nothing was imported to look them up in. A sea lane is named by the vendor code, not the group's global code.
    /// </summary>
    private string? Unknown(IEnumerable<FreightNode> nodes)
    {
        string[] named = [.. nodes.Where(n => n.Kind == FreightNode.Vendor && !n.IsAny).Select(n => n.Code).Distinct()];
        if (named.Length == 0 || lake == null || !lake.Has("VENDOR_MASTER")) return null;
        using DataFrame rows = new Storage.LakeWarehouse(lake).Read("VENDOR_MASTER", "VendorCode", "GlobalCode");
        List<Coded> vendors = rows.AsQueryable<Coded>().ToList();
        HashSet<string> codes = [.. vendors.Select(v => v.VendorCode)];
        if (named.FirstOrDefault(c => !codes.Contains(c)) is not string code) return null;
        string[] by = [.. vendors.Where(v => v.GlobalCode == code).Select(v => v.VendorCode).Distinct().Order(StringComparer.Ordinal)];
        return by.Length > 0
            ? $"Vendor {code} is a global code. Enter the vendor code instead: {string.Join(" or ", by)}."
            : $"Vendor {code} is not in the vendor master of the latest data import.";
    }

    private static string Named(int count, string what, string wrong) => count == 1 ? wrong : $"{what}: {wrong}";

    private static string? Wrong(FreightRate rate)
    {
        if (Lane(rate.Mode, rate.From, rate.To) is string wrong) return wrong;
        if (!(double.IsFinite(rate.Base) && rate.Base >= 0)) return "The base charge must be zero or more.";
        if (!(double.IsFinite(rate.PerTon) && rate.PerTon >= 0)) return "The rate per revenue ton must be zero or more.";
        return Period(rate.ValidFrom, rate.ValidTo);
    }

    private static string? Wrong(FreightUnit unit)
    {
        if (Lane(unit.Mode, unit.From, unit.To) is string wrong) return wrong;
        if (unit.Unit == "") return "A unit name is required, such as 20GP or 10 t.";
        if (!(double.IsFinite(unit.Price) && unit.Price > 0)) return "The price must be more than zero.";
        if (!(double.IsFinite(unit.Kg) && unit.Kg > 0)) return "The payload in kg must be more than zero.";
        if (!(double.IsFinite(unit.Litres) && unit.Litres > 0)) return "The capacity in litres must be more than zero.";
        if (unit.LengthM is double m && !(double.IsFinite(m) && m > 0)) return "The length must be more than zero, or left empty.";
        if (unit.Mode == FreightModes.Truck && unit.LengthM == null) return "A truck's bed length is required: long goods need a bed that takes them.";
        if (unit.Mode == FreightModes.Truck && unit.From.Kind == FreightNode.Warehouse && unit.To.Kind == FreightNode.Warehouse && !unit.From.IsAny)
            return "Trucks between warehouses are chartered by destination: the warehouses that supply it load the same trucks. Enter the origin as any warehouse (*).";
        return Period(unit.ValidFrom, unit.ValidTo);
    }

    private static string? Period(DateOnly? from, DateOnly? to) => from is DateOnly f && to is DateOnly t && t < f ? "The end of validity must not be before its start." : null;

    /// <summary>Why a tariff's period overlaps another's of the same lane (and unit), else null: the one of the same start it replaces.</summary>
    private static string? Overlap<T, TKey>(T tariff, IEnumerable<T> others, Func<T, TKey> key, Func<T, (DateOnly? From, DateOnly? To)> period, string what)
    {
        (DateOnly? from, DateOnly? to) = period(tariff);
        foreach (T other in others.Where(o => EqualityComparer<TKey>.Default.Equals(key(o), key(tariff))))
        {
            (DateOnly? f, DateOnly? t) = period(other);
            if (f == from) continue;
            if ((from ?? DateOnly.MinValue) <= (t ?? DateOnly.MaxValue) && (f ?? DateOnly.MinValue) <= (to ?? DateOnly.MaxValue))
                return $"Its validity overlaps the {what} valid {Said(f, t)}. End that one first, or start this one after it.";
        }
        return null;
    }

    /// <summary>"from 2027-01-01 to 2027-03-31", "until further notice".</summary>
    public static string Said(DateOnly? from, DateOnly? to) => (from, to) switch
    {
        (null, null) => "at all times",
        (DateOnly f, null) => $"from {f:yyyy-MM-dd}",
        (null, DateOnly t) => $"until {t:yyyy-MM-dd}",
        (DateOnly f, DateOnly t) => $"from {f:yyyy-MM-dd} to {t:yyyy-MM-dd}",
    };

    private static string Since(DateOnly? from) => from is DateOnly f ? $" valid from {f:yyyy-MM-dd}" : "";

    /// <summary>Why a lane cannot be so, else null.</summary>
    private static string? Lane(string mode, FreightNode from, FreightNode to)
    {
        if (!FreightModes.All.Contains(mode)) return $"The mode must be one of {string.Join(", ", FreightModes.All)}.";
        foreach (FreightNode node in new[] { from, to })
        {
            if (!FreightNode.Kinds.Contains(node.Kind)) return $"A node's type must be one of {string.Join(", ", FreightNode.Kinds)}.";
            if (node.Code == "") return "Origin and destination codes are required: a code, or * for any node of that type.";
        }
        if (from == to && !from.IsAny) return "Origin and destination must differ.";
        return null;
    }

    private static FreightNode Node(FreightNode? node) => new(node?.Kind?.Trim() ?? "", node?.Code?.Trim() ?? "");
}
