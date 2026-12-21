using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Fcl;
using QMS.Core.Network;
using QMS.Core.Storage;

namespace QMS.Core.Freight;

/// <summary>
/// A row of FREIGHT_TARIFFS: a tariff as a run took it, valid on its day. <paramref name="Charged"/> is
/// <see cref="FreightUse.Quantity"/> (with the base and the rate a revenue ton), <see cref="FreightUse.ByUnit"/>, or
/// <see cref="FreightUse.AtNode"/>: a charge at the node From, its kind in To, its basis in Unit, its amount in Price and
/// the kilograms a cubic metre counts for in Kg; or <see cref="FreightUse.Transit"/>, a lane's transit days in Price;
/// <paramref name="Unit"/> is "" but of a unit or a charge.
/// </summary>
public sealed record FreightTariffRow(
    string Charged, string Mode, string FromType, string From, string ToType, string To, string Unit, double? Base, double? PerTon, double? Price, double? Kg,
    double? Litres, double? LengthM, DateOnly? ValidFrom, DateOnly? ValidTo, string Source, DateOnly CalcDate);

/// <summary>What a lane of a plan was charged by: a tariff, a value worked out from the actuals, the settings, or nothing known.</summary>
/// <param name="Charge">What of the lane it is: its charges by quantity, or the units it charters.</param>
/// <param name="Detail">The figures, in words.</param>
public sealed record LaneCharge(string Mode, FreightNode From, FreightNode To, string Charge, string Basis, string Detail)
{
    public bool HasTariff => Basis == FreightUse.Tariff;
}

/// <summary>
/// The tariffs a run took (FREIGHT_TARIFFS, a table of the plan), and what each lane the plan used was charged by: where it
/// had no tariff, it was planned all the same, by an estimate from what the actuals say, and is shown as such.
/// </summary>
public static class FreightUse
{
    public const string Name = "FREIGHT_TARIFFS";

    public static readonly string[] Key = ["Charged", "Mode", "FromType", "From", "ToType", "To", "Unit"];

    public const string Quantity = "quantity", ByUnit = "unit", AtNode = "node", Transit = "transit";

    public const string Tariff = "Tariff", Estimated = "Estimated from freight invoices", Unknown = "No tariff",
        Assumed = "No charge entered: assumed", FromSettings = "Settings", Derived = "Derived from shipments";

    /// <summary>The rows of a book of one day.</summary>
    public static List<FreightTariffRow> Rows(FreightBook day, DateOnly asOf) =>
    [
        .. day.Rates.Select(r => new FreightTariffRow(Quantity, r.Mode, r.From.Kind, r.From.Code, r.To.Kind, r.To.Code, "", r.Base, r.PerTon, null, null, null, null,
            r.ValidFrom, r.ValidTo, r.Source, asOf)),
        .. day.Units.Select(u => new FreightTariffRow(ByUnit, u.Mode, u.From.Kind, u.From.Code, u.To.Kind, u.To.Code, u.Unit, null, null, u.Price, u.Kg, u.Litres, u.LengthM,
            u.ValidFrom, u.ValidTo, u.Source, asOf)),
        .. day.Charges.Select(c => new FreightTariffRow(AtNode, c.Mode, c.Node.Kind, c.Node.Code, "", c.Kind, c.Basis, null, null, c.Amount, c.KgPerM3, null, null,
            c.ValidFrom, c.ValidTo, c.Source, asOf)),
        .. day.Transits.Select(t => new FreightTariffRow(Transit, t.Mode, t.From.Kind, t.From.Code, t.To.Kind, t.To.Code, "", null, null, t.Days, null, null, null,
            t.ValidFrom, t.ValidTo, t.Source, asOf)),
    ];

    /// <summary>The book the rows were.</summary>
    public static FreightBook Book(IEnumerable<FreightTariffRow> rows)
    {
        List<FreightTariffRow> all = [.. rows];
        return new(
            [.. all.Where(r => r.Charged == Quantity).Select(r => new FreightRate(r.Mode, new(r.FromType, r.From), new(r.ToType, r.To), r.Base ?? 0, r.PerTon ?? 0,
                ValidFrom: r.ValidFrom, ValidTo: r.ValidTo, Source: r.Source))],
            [.. all.Where(r => r.Charged == ByUnit).Select(r => new FreightUnit(r.Mode, new(r.FromType, r.From), new(r.ToType, r.To), r.Unit, r.Price ?? 0, r.Kg ?? 0, r.Litres ?? 0,
                r.LengthM, ValidFrom: r.ValidFrom, ValidTo: r.ValidTo, Source: r.Source))],
            [.. all.Where(r => r.Charged == AtNode).Select(r => new FreightNodeCharge(r.Mode, new(r.FromType, r.From), r.To, r.Unit, r.Price ?? 0, r.Kg,
                ValidFrom: r.ValidFrom, ValidTo: r.ValidTo, Source: r.Source))],
            [.. all.Where(r => r.Charged == Transit).Select(r => new FreightTransit(r.Mode, new(r.FromType, r.From), new(r.ToType, r.To), r.Price ?? 0,
                ValidFrom: r.ValidFrom, ValidTo: r.ValidTo, Source: r.Source))]);
    }

    /// <summary>
    /// What each lane of the published plan of <paramref name="day"/> was charged by: the vendors' sailings and the lanes
    /// between warehouses. Null where that plan kept no record of its tariffs (made before they were kept).
    /// </summary>
    public static List<LaneCharge>? Of(PlanLake lake, DateOnly day)
    {
        if (!Kept(lake, Name, day)) return null;
        FreightBook book;
        using (DataFrame rows = lake.ReadDay(Name, day, PlanLake.Main)) book = Book(rows.AsQueryable<FreightTariffRow>().ToList());
        List<LaneCharge> charges = [];
        if (Kept(lake, Loading.Lanes, day))
        {
            using DataFrame sea = lake.ReadDay(Loading.Lanes, day, PlanLake.Main);
            foreach (LaneRow lane in sea.AsQueryable<LaneRow>().OrderBy(l => l.VendorCode).ToList())
            {
                FreightNode from = new(FreightNode.Vendor, lane.VendorCode), port = FreightNode.SharedPort;
                string lcl = $"¥{lane.LclBase:N0} a shipment and ¥{lane.LclPerTon:N0} a revenue ton";
                charges.Add(new(FreightModes.Vessel, from, port, "LCL", book.Rate(FreightModes.Vessel, from, port) != null ? Tariff : Estimated, lcl));
                bool tariffed = book.UnitsOf(FreightModes.Vessel, from, port).Count > 0;
                string containers = string.Join(", ", lane.ToLane().Containers.Select(c => $"{c.Name} at ¥{c.Price:N0} for {c.Kg:N0} kg and {c.Litres:N0} litres"));
                charges.Add(new(FreightModes.Vessel, from, port, "Containers", tariffed ? Tariff : Estimated,
                    tariffed ? containers : $"{containers}: the price of 7.5 t by LCL."));
            }
            // The charges at the port, the same for every sailing: kept as the lanes have them.
            if (sea.AsQueryable<LaneRow>().Select(l => l.Domestic).ToList() is [double domestic, ..])
            {
                FreightNode atPort = FreightNode.SharedPort, warehouses = new(FreightNode.Warehouse, FreightNode.Any);
                // Those planning took: the amounts a shipment (a charge by weight or value alone leaves the sailing assumed).
                FreightNodeCharge[] entered = [.. book.Charges.Where(c => c.Mode == FreightModes.Vessel && (c.Node == atPort || c.Node == atPort.AnyOfKind()) && ChargeBases.Planned(c.Basis))];
                charges.Add(entered.Length > 0
                    ? new(FreightModes.Vessel, atPort, warehouses, "Port charges", entered.All(c => c.Source == FreightSources.Derived) ? Derived : Tariff, $"¥{domestic:N0} a sailing: " + string.Join(", ", entered.Select(c => $"{c.Kind} {Said(c)}")))
                    : SettingsDay(lake, day)
                        ? new(FreightModes.Vessel, atPort, warehouses, "Port charges", FromSettings, $"¥{domestic:N0} a sailing for customs clearance and delivery, as the settings had it.")
                        : new(FreightModes.Vessel, atPort, warehouses, "Port charges", Assumed, $"¥{domestic:N0} a sailing for customs clearance and delivery."));
            }
        }
        if (lake.Has(SupplyLanes.Table))
        {
            using DataFrame rows = new LakeWarehouse(lake).Read(SupplyLanes.Table, SupplyLane.Columns);
            List<SupplyLane> lanes = rows.AsQueryable<SupplyLane>().Where(l => l.IS_ACTIVE == "Y").ToList();
            foreach (SupplyLane lane in lanes.OrderBy(l => l.FromWarehouse).ThenBy(l => l.ToWarehouse))
            {
                FreightNode from = new(FreightNode.Warehouse, lane.FromWarehouse), to = new(FreightNode.Warehouse, lane.ToWarehouse);
                charges.Add(book.Rate(FreightModes.Courier, from, to) is FreightRate parcel
                    ? new(FreightModes.Courier, from, to, "Parcels", Tariff, $"¥{parcel.Base:N0} a week and ¥{parcel.PerTon:N0} a revenue ton")
                    : new(FreightModes.Courier, from, to, "Parcels", Unknown, "Parcels are planned at no cost."));
            }
            foreach (string to in lanes.Select(l => l.ToWarehouse).Distinct().Order(StringComparer.Ordinal))
            {
                FreightNode any = new(FreightNode.Warehouse, FreightNode.Any), at = new(FreightNode.Warehouse, to);
                IReadOnlyList<FreightUnit> trucks = book.UnitsOf(FreightModes.Truck, any, at);
                charges.Add(trucks.Count > 0
                    ? new(FreightModes.Truck, any, at, "Trucks", Tariff, string.Join(", ", trucks.Select(t => $"{t.Unit} at ¥{t.Price:N0}")))
                    : new(FreightModes.Truck, any, at, "Trucks", Unknown,
                        $"Common truck sizes at estimated prices: {string.Join(", ", TruckType.Common.Select(t => $"{t.Name} at ¥{t.Price:N0}"))}."));
            }
        }
        return charges;
    }

    /// <summary>A charge at a node in words: "¥12,000 a shipment".</summary>
    public static string Said(FreightNodeCharge c) => c.Basis switch
    {
        ChargeBases.ChargeableKg => $"¥{c.Amount:N0} a chargeable kg (not yet planned)",
        ChargeBases.GoodsValue => $"{c.Amount:0.##}% of the goods value (not yet planned)",
        ChargeBases.Miscellaneous => $"¥{c.Amount:N0} a shipment, miscellaneous",
        _ => $"¥{c.Amount:N0} a shipment",
    };

    /// <summary>Whether the plan of the day took its port charge from the settings: planned before port charges were kept as tariffs.</summary>
    private static bool SettingsDay(PlanLake lake, DateOnly day)
    {
        if (!Kept(lake, Runs.PlanParameters.Name, day)) return false;
        using DataFrame rows = lake.ReadDay(Runs.PlanParameters.Name, day, PlanLake.Main);
        return rows.AsQueryable<Runs.PlanParameter>().Any(p => p.Name == "consolidation.domestic");
    }

    private static bool Kept(PlanLake lake, string table, DateOnly day) => lake.Has(table) && lake.LatestDay(table, day, PlanLake.Main) == day;
}
