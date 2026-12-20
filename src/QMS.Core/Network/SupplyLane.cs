namespace QMS.Core.Network;

/// <summary>
/// A lane of the supply network between two warehouses (SUPPLY_LANE, the ERP's): <paramref name="ToWarehouse"/> is supplied
/// from <paramref name="FromWarehouse"/>. The same goods are a purchase order there, from the internal vendor
/// <paramref name="VendorCode"/>, and a transfer order here, of an internal customer (<see cref="Customer"/>). The lane is
/// all the ERP says: what goes by it costs what the freight tariffs say (<see cref="Freight.FreightBook"/>).
/// </summary>
/// <remarks>
/// A lane goes one way. A branch that takes what it wants and gives nothing back is a lane to it and none from it: nothing
/// more has to say so.
/// </remarks>
public sealed record SupplyLane(string FromWarehouse, string ToWarehouse, string VendorCode, string TransportMode, string? IS_ACTIVE = "Y")
{
    /// <summary>The columns of SUPPLY_LANE that are read: an older one also had the parcels' charges, which the tariffs keep now.</summary>
    public static readonly string[] Columns = [nameof(FromWarehouse), nameof(ToWarehouse), nameof(VendorCode), nameof(TransportMode), nameof(IS_ACTIVE)];
}

/// <summary>
/// A customer, from CUSTOMER_MASTER. <paramref name="IS_DEMAND"/> is N where what it orders is no demand to forecast: an
/// internal customer code, under which another warehouse orders goods that it is to be sent. A customer who takes goods from
/// consignment is a customer (its orders are transfers in the ERP too: the order type does not tell).
/// </summary>
/// <remarks>
/// What such a customer needs is to be planned where it is needed: by the lane to its warehouse (<see cref="SupplyLane"/>).
/// Marked N without one, nobody plans it.
/// </remarks>
public sealed record Customer(string CustomerCode, string? IS_DEMAND)
{
    public const string Table = "CUSTOMER_MASTER";
}

/// <summary>The network of the warehouses: its lanes, and the order its nodes are planned in.</summary>
public static class SupplyLanes
{
    public const string Table = "SUPPLY_LANE";

    /// <summary>
    /// The lanes by the level they are planned at, the last warehouses first: what a warehouse sends on is demand of its
    /// own, so it is planned after those it supplies. The lanes to a warehouse are planned together: they share its trucks.
    /// </summary>
    /// <exception cref="InvalidOperationException">A warehouse supplies itself in the end.</exception>
    public static IReadOnlyList<IReadOnlyList<SupplyLane>> Levels(IReadOnlyList<SupplyLane> lanes)
    {
        ILookup<string, string> sources = lanes.ToLookup(l => l.ToWarehouse, l => l.FromWarehouse);
        int Depth(string warehouse, int steps)
        {
            if (steps > lanes.Count) throw new InvalidOperationException($"{Table}: warehouse {warehouse} supplies itself in the end.");
            return sources[warehouse].Select(s => Depth(s, steps + 1) + 1).DefaultIfEmpty(0).Max();
        }
        return [.. lanes.GroupBy(l => Depth(l.ToWarehouse, 0)).OrderByDescending(g => g.Key)
            .Select(g => (IReadOnlyList<SupplyLane>)[.. g.OrderBy(l => l.ToWarehouse, StringComparer.Ordinal).ThenBy(l => l.FromWarehouse, StringComparer.Ordinal)])];
    }

    /// <summary>Each warehouse with those it supplies, directly or through others.</summary>
    public static IReadOnlyList<(string From, string To)> Supplied(IReadOnlyList<SupplyLane> lanes)
    {
        ILookup<string, string> sources = lanes.ToLookup(l => l.ToWarehouse, l => l.FromWarehouse);
        IEnumerable<string> Above(string warehouse) => sources[warehouse].SelectMany(s => Above(s).Prepend(s));
        return [.. lanes.Select(l => l.ToWarehouse).Distinct().SelectMany(to => Above(to).Distinct().Select(from => (from, to)))];
    }
}
