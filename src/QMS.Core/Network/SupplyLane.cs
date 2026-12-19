namespace QMS.Core.Network;

/// <summary>
/// A lane of the supply network between two warehouses (SUPPLY_LANE, the ERP's): <paramref name="ToWarehouse"/> is supplied
/// from <paramref name="FromWarehouse"/>. The same goods are a purchase order there, from the internal vendor
/// <paramref name="VendorCode"/>, and a transfer order here, of an internal customer (<see cref="Customer"/>). What goes by parcel costs <paramref name="ParcelBase"/> a week and
/// <paramref name="ParcelPerTon"/> a revenue ton (tonnes or cubic metres, the greater); a truck <paramref name="TruckPrice"/>.
/// </summary>
/// <remarks>
/// A lane goes one way. A branch that takes what it wants and gives nothing back is a lane to it and none from it: nothing
/// more has to say so.
/// </remarks>
public sealed record SupplyLane(
    string FromWarehouse, string ToWarehouse, string VendorCode, string TransportMode, double ParcelBase, double ParcelPerTon, double TruckPrice,
    long TruckKg, long TruckLitres, string? IS_ACTIVE = "Y")
{
    /// <summary>Its charges, as the sailings' are: parcels for LCL, trucks for boxes.</summary>
    public Fcl.Lane Charges => new(ParcelBase, ParcelPerTon, TruckPrice, TruckKg, TruckLitres);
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
    /// own, so it is planned after those it supplies.
    /// </summary>
    /// <exception cref="InvalidOperationException">A warehouse has two lanes to it, or supplies itself in the end.</exception>
    public static IReadOnlyList<IReadOnlyList<SupplyLane>> Levels(IReadOnlyList<SupplyLane> lanes)
    {
        if (lanes.GroupBy(l => l.ToWarehouse).FirstOrDefault(g => g.Count() > 1) is { } twice)
            throw new InvalidOperationException($"{Table}: warehouse {twice.Key} is supplied from {string.Join(" and ", twice.Select(l => l.FromWarehouse))}: one source a warehouse.");
        Dictionary<string, SupplyLane> to = lanes.ToDictionary(l => l.ToWarehouse);
        int Depth(SupplyLane lane)
        {
            int depth = 0;
            for (SupplyLane? at = lane; at != null; at = to.GetValueOrDefault(at.FromWarehouse))
                if (++depth > lanes.Count) throw new InvalidOperationException($"{Table}: warehouse {lane.ToWarehouse} supplies itself in the end.");
            return depth;
        }
        return [.. lanes.GroupBy(Depth).OrderByDescending(g => g.Key).Select(g => (IReadOnlyList<SupplyLane>)[.. g.OrderBy(l => l.ToWarehouse, StringComparer.Ordinal)])];
    }

    /// <summary>Each warehouse with those it supplies, directly or through others.</summary>
    public static IReadOnlyList<(string From, string To)> Supplied(IReadOnlyList<SupplyLane> lanes)
    {
        Dictionary<string, SupplyLane> to = lanes.ToDictionary(l => l.ToWarehouse);
        List<(string, string)> pairs = [];
        foreach (SupplyLane lane in lanes)
            for (SupplyLane? at = lane; at != null; at = to.GetValueOrDefault(at.FromWarehouse)) pairs.Add((at.FromWarehouse, lane.ToWarehouse));
        return pairs;
    }
}
