using QMS.Core.Accounts;

namespace QMS.Core.Freight;

/// <summary>
/// The freight tariffs, kept by a manager, for the pages and the API alike: who asks is checked here. What planning takes
/// of them so far is <see cref="Used"/>; the rest is kept for the planning still to come.
/// </summary>
public sealed class FreightDesk(FreightTariffs tariffs)
{
    /// <summary>The tariffs: for everyone, so that they know what the plans are costed by.</summary>
    public FreightBook Book() => tariffs.Now();

    public string? Set(Person by, FreightRate rate)
    {
        if (by.Lacks(Right.Freight) is string no) return no;
        rate = rate with { Mode = rate.Mode?.Trim() ?? "", From = Node(rate.From), To = Node(rate.To) };
        if (Lane(rate.Mode, rate.From, rate.To) is string wrong) return wrong;
        if (!(double.IsFinite(rate.Base) && rate.Base >= 0)) return "The base charge must be zero or more.";
        if (!(double.IsFinite(rate.PerTon) && rate.PerTon >= 0)) return "The rate per revenue ton must be zero or more.";
        tariffs.Set(rate, by.Login);
        return null;
    }

    public string? Set(Person by, FreightUnit unit)
    {
        if (by.Lacks(Right.Freight) is string no) return no;
        unit = unit with { Mode = unit.Mode?.Trim() ?? "", From = Node(unit.From), To = Node(unit.To), Unit = unit.Unit?.Trim() ?? "" };
        if (Lane(unit.Mode, unit.From, unit.To) is string wrong) return wrong;
        if (unit.Unit == "") return "A unit name is required, such as 20GP or 10 t.";
        if (!(double.IsFinite(unit.Price) && unit.Price > 0)) return "The price must be more than zero.";
        if (!(double.IsFinite(unit.Kg) && unit.Kg > 0)) return "The payload in kg must be more than zero.";
        if (!(double.IsFinite(unit.Litres) && unit.Litres > 0)) return "The capacity in litres must be more than zero.";
        if (unit.LengthM is double m && !(double.IsFinite(m) && m > 0)) return "The length must be more than zero, or left empty.";
        if (unit.Mode == FreightModes.Truck && unit.LengthM == null) return "A truck's bed length is required: long goods need a bed that takes them.";
        if (unit.Mode == FreightModes.Truck && unit.From.Kind == FreightNode.Warehouse && unit.To.Kind == FreightNode.Warehouse && !unit.From.IsAny)
            return "Trucks between warehouses are chartered by destination: the warehouses that supply it load the same trucks. Enter the origin as any warehouse (*).";
        if (unit.Mode == FreightModes.Vessel && tariffs.Now().Units.Any(u => u.Mode == unit.Mode && u.From == unit.From && u.To == unit.To && u.Unit != unit.Unit))
            return "This sea lane already has a container type. Planning with several container types on one lane is not yet available.";
        tariffs.Set(unit, by.Login);
        return null;
    }

    public string? RemoveRate(Person by, string mode, FreightNode from, FreightNode to)
    {
        if (by.Lacks(Right.Freight) is string no) return no;
        (from, to) = (Node(from), Node(to));
        if (tariffs.Now().Rates.All(r => (r.Mode, r.From, r.To) != (mode, from, to))) return $"No {mode} rate exists from {from} to {to}.";
        tariffs.RemoveRate(mode, from, to, by.Login);
        return null;
    }

    public string? RemoveUnit(Person by, string mode, FreightNode from, FreightNode to, string unit)
    {
        if (by.Lacks(Right.Freight) is string no) return no;
        (from, to, unit) = (Node(from), Node(to), unit?.Trim() ?? "");
        if (tariffs.Now().Units.All(u => (u.Mode, u.From, u.To, u.Unit) != (mode, from, to, unit))) return $"No {mode} unit {unit} exists from {from} to {to}.";
        tariffs.RemoveUnit(mode, from, to, unit, by.Login);
        return null;
    }

    /// <summary>What planning takes a tariff of this lane for so far; null where it does not yet.</summary>
    public static string? Used(string mode, FreightNode from, FreightNode to, bool unit) => (mode, from.Kind, to.Kind, unit) switch
    {
        (FreightModes.Vessel, FreightNode.Vendor, FreightNode.Port, false) when to == FreightNode.SharedPort => "LCL charges of the vendor's sailings",
        (FreightModes.Vessel, FreightNode.Vendor, FreightNode.Port, true) when to == FreightNode.SharedPort => "The container of the vendor's sailings",
        (FreightModes.Truck, FreightNode.Warehouse, FreightNode.Warehouse, true) => "Trucks between warehouses",
        (FreightModes.Courier, FreightNode.Warehouse, FreightNode.Warehouse, false) => "Parcels between warehouses",
        _ => null,
    };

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
