using Microsoft.Data.Sqlite;
using QMS.Core.Decisions;

namespace QMS.Core.Freight;

/// <summary>The ways goods travel, as the tariffs name them.</summary>
public static class FreightModes
{
    public const string Vessel = "Vessel", Truck = "Truck", Train = "Train", Air = "Air", Courier = "Courier";

    public static readonly IReadOnlyList<string> All = [Vessel, Truck, Train, Air, Courier];
}

/// <summary>
/// A node of the network goods travel through: a vendor, a warehouse, a port or a logistics centre, by its kind and its code;
/// the code <see cref="Any"/> stands for every node of its kind.
/// </summary>
public sealed record FreightNode(string Kind, string Code)
{
    public const string Vendor = "Vendor", Warehouse = "Warehouse", Port = "Port", Centre = "Centre";

    public static readonly IReadOnlyList<string> Kinds = [Vendor, Warehouse, Port, Centre];

    public const string Any = "*";

    /// <summary>The port the warehouses share: where the sea lanes end, and the domestic leg begins.</summary>
    public static readonly FreightNode SharedPort = new(Port, Fcl.FclSimulation.Port);

    [System.Text.Json.Serialization.JsonIgnore]
    public bool IsAny => Code == Any;

    /// <summary>Every node of its kind.</summary>
    public FreightNode AnyOfKind() => this with { Code = Any };

    public override string ToString() => IsAny ? $"any {Kind.ToLowerInvariant()}" : $"{Kind.ToLowerInvariant()} {Code}";
}

/// <summary>Where a tariff came from: entered by hand, imported from a file another system made, or derived from the shipments.</summary>
public static class FreightSources
{
    public const string Entered = "entered", Imported = "imported";

    /// <summary>Worked out from the actual shipments for a run, where nothing was entered; never kept in the planners' file.</summary>
    public const string Derived = "derived";
}

/// <summary>
/// A charge by quantity on a lane, a leg of the network from one node to another: <paramref name="Base"/> a shipment and
/// <paramref name="PerTon"/> a revenue ton (the tonnes or the cubic metres, whichever is more). LCL, parcels, groupage and
/// consolidated air are charged so. Yen. It holds from <paramref name="ValidFrom"/> to <paramref name="ValidTo"/>, each
/// day included; null: since always, for good.
/// </summary>
public sealed record FreightRate(
    string Mode, FreightNode From, FreightNode To, double Base, double PerTon, string SetBy = "", DateTime SetAt = default,
    DateOnly? ValidFrom = null, DateOnly? ValidTo = null, string Source = FreightSources.Entered)
{
    public bool HoldsOn(DateOnly day) => (ValidFrom ?? DateOnly.MinValue) <= day && day <= (ValidTo ?? DateOnly.MaxValue);
}

/// <summary>
/// A unit chartered whole on a lane, at <paramref name="Price"/> a trip full or not: a container, a truck, a railway container,
/// an aircraft. It carries up to <paramref name="Kg"/> kilograms and <paramref name="Litres"/> litres, and goods up to
/// <paramref name="LengthM"/> metres long where that is known. Yen. Valid as <see cref="FreightRate"/> is.
/// </summary>
public sealed record FreightUnit(
    string Mode, FreightNode From, FreightNode To, string Unit, double Price, double Kg, double Litres, double? LengthM = null, string SetBy = "", DateTime SetAt = default,
    DateOnly? ValidFrom = null, DateOnly? ValidTo = null, string Source = FreightSources.Entered)
{
    public bool HoldsOn(DateOnly day) => (ValidFrom ?? DateOnly.MinValue) <= day && day <= (ValidTo ?? DateOnly.MaxValue);
}

/// <summary>How a charge at a node is worked out for a shipment.</summary>
public static class ChargeBases
{
    /// <summary>A fixed amount a shipment; an amount a chargeable kilogram; a per cent of the goods' value; another amount a shipment, kept apart.</summary>
    public const string Shipment = "Shipment", ChargeableKg = "ChargeableKg", GoodsValue = "GoodsValue", Miscellaneous = "Miscellaneous";

    public static readonly IReadOnlyList<string> All = [Shipment, ChargeableKg, GoodsValue, Miscellaneous];

    /// <summary>Those planning charges a shipment by, so far: the amounts a shipment.</summary>
    public static bool Planned(string basis) => basis is Shipment or Miscellaneous;

    public static string Said(string basis) => basis switch
    {
        Shipment => "Per shipment",
        ChargeableKg => "Per chargeable kg",
        GoodsValue => "Share of goods value",
        Miscellaneous => "Miscellaneous",
        _ => basis,
    };

    /// <summary>The kilograms a cubic metre counts for, by default, where the chargeable weight is the greater of the two: air 167 (6,000 cm³ a kg), parcels 200, else 1,000 (W/M).</summary>
    public static double KgPerM3(string mode) => mode switch { FreightModes.Air => 167, FreightModes.Courier => 200, _ => 1_000 };
}

/// <summary>
/// A charge at a node of the network on the shipments that come through it by a mode: customs clearance, devanning,
/// handling, the delivery on (<paramref name="Kind"/>, as a shipment's charges name them), worked out by
/// <paramref name="Basis"/>: <paramref name="Amount"/> yen a shipment, yen a chargeable kilogram (the gross weight or the
/// volume at <paramref name="KgPerM3"/>, whichever is more), or a per cent of the goods' value. Valid as a rate is.
/// </summary>
public sealed record FreightNodeCharge(
    string Mode, FreightNode Node, string Kind, string Basis, double Amount, double? KgPerM3 = null, string SetBy = "", DateTime SetAt = default,
    DateOnly? ValidFrom = null, DateOnly? ValidTo = null, string Source = FreightSources.Entered)
{
    public bool HoldsOn(DateOnly day) => (ValidFrom ?? DateOnly.MinValue) <= day && day <= (ValidTo ?? DateOnly.MaxValue);
}

/// <summary>
/// The days goods take on a lane, from leaving <paramref name="From"/> to reaching <paramref name="To"/>, by a mode: entered
/// or imported, they come before the transport days measured from the deliveries. Valid as a rate is.
/// </summary>
public sealed record FreightTransit(
    string Mode, FreightNode From, FreightNode To, double Days, string SetBy = "", DateTime SetAt = default, DateOnly? ValidFrom = null, DateOnly? ValidTo = null,
    string Source = FreightSources.Entered)
{
    public bool HoldsOn(DateOnly day) => (ValidFrom ?? DateOnly.MinValue) <= day && day <= (ValidTo ?? DateOnly.MaxValue);
}

/// <summary>
/// The freight tariffs the planners keep: the charges by quantity of each lane, and the units it charters. Where a lane has
/// no tariff of its own, the nearest lane between any nodes of the same kinds stands for it. The lookups are of a book of
/// one day (<see cref="On"/>), in which a lane has one tariff of each kind.
/// </summary>
public sealed record FreightBook(
    IReadOnlyList<FreightRate> Rates, IReadOnlyList<FreightUnit> Units, IReadOnlyList<FreightNodeCharge>? NodeCharges = null, IReadOnlyList<FreightTransit>? LaneTransits = null)
{
    /// <summary>The lanes' transit days.</summary>
    public IReadOnlyList<FreightTransit> Transits => LaneTransits ?? [];

    /// <summary>The transit days of a lane of its own, else the nearest that stands for it; null where none.</summary>
    public FreightTransit? Transit(string mode, FreightNode from, FreightNode to) =>
        Levels(from, to).Select(l => Transits.FirstOrDefault(t => t.Mode == mode && t.From == l.From && t.To == l.To)).FirstOrDefault(t => t != null);

    /// <summary>
    /// The days from a vendor to a warehouse by a mode: the lane's own (or the nearest), else the vendor's lane to the port the
    /// warehouses share and the port's on to the warehouse, both; null where neither is, with how they were found.
    /// </summary>
    public (double Days, string How)? TransitDays(string mode, FreightNode from, FreightNode to)
    {
        if (Transit(mode, from, to) is FreightTransit direct) return (direct.Days, $"lane {from} to {to}");
        if (Transit(mode, from, FreightNode.SharedPort) is FreightTransit toPort && Transit(mode, FreightNode.SharedPort, to) is FreightTransit on)
            return (toPort.Days + on.Days, $"lanes {from} to {FreightNode.SharedPort} ({toPort.Days:0.#} days) and on to {to} ({on.Days:0.#} days)");
        return null;
    }
    public static readonly FreightBook Empty = new([], []);

    /// <summary>The charges at nodes: customs clearance, devanning, handling, delivery on.</summary>
    public IReadOnlyList<FreightNodeCharge> Charges => NodeCharges ?? [];

    public bool IsEmpty => Rates.Count == 0 && Units.Count == 0 && Charges.Count == 0 && Transits.Count == 0;

    /// <summary>The tariffs that hold on <paramref name="day"/>.</summary>
    public FreightBook On(DateOnly day) =>
        new([.. Rates.Where(r => r.HoldsOn(day))], [.. Units.Where(u => u.HoldsOn(day))], [.. Charges.Where(c => c.HoldsOn(day))], [.. Transits.Where(t => t.HoldsOn(day))]);

    /// <summary>
    /// What a shipment by <paramref name="mode"/> through <paramref name="node"/> is charged there as planning takes it: the
    /// amounts a shipment, of the node's own charges, else of those of any node of its kind; null where it has none planning
    /// takes (charges by weight or value alone are not yet planned).
    /// </summary>
    public double? ShipmentCharge(string mode, FreightNode node)
    {
        foreach (FreightNode at in new[] { node, node.AnyOfKind() }.Distinct())
        {
            FreightNodeCharge[] found = [.. Charges.Where(c => c.Mode == mode && c.Node == at && ChargeBases.Planned(c.Basis))];
            if (found.Length > 0) return found.Sum(c => c.Amount);
        }
        return null;
    }

    /// <summary>The charge by quantity from <paramref name="from"/> to <paramref name="to"/>: the lane's own, else the nearest that stands for it; null where none.</summary>
    public FreightRate? Rate(string mode, FreightNode from, FreightNode to) =>
        Levels(from, to).Select(l => Rates.FirstOrDefault(r => r.Mode == mode && r.From == l.From && r.To == l.To)).FirstOrDefault(r => r != null);

    /// <summary>
    /// The units chartered from <paramref name="from"/> to <paramref name="to"/>, the cheapest first: the lane's own, else those
    /// of the nearest lane that stands for it, all of one lane (so a lane of its own may leave out a unit the others have).
    /// </summary>
    public IReadOnlyList<FreightUnit> UnitsOf(string mode, FreightNode from, FreightNode to) =>
        Levels(from, to).Select(l => Units.Where(u => u.Mode == mode && u.From == l.From && u.To == l.To).OrderBy(u => u.Price).ThenBy(u => u.Unit, StringComparer.Ordinal).ToList())
            .FirstOrDefault(u => u.Count > 0) ?? [];

    /// <summary>The lanes that stand for one, nearest first: its own, from it to any node of its end's kind, from any to its end, any to any.</summary>
    private static IEnumerable<(FreightNode From, FreightNode To)> Levels(FreightNode from, FreightNode to) =>
        new[] { (from, to), (from, to.AnyOfKind()), (from.AnyOfKind(), to), (from.AnyOfKind(), to.AnyOfKind()) }.Distinct();
}

/// <summary>
/// The freight tariffs in the planners' file, entered or imported: set, changed and removed by lane and the day they hold
/// from, every change kept.
/// </summary>
public sealed class FreightTariffs(string path)
{
    /// <summary>The thirty-seventh migration.</summary>
    public const string Schema = """
        CREATE TABLE freight_rate (
            id INTEGER PRIMARY KEY,
            mode TEXT NOT NULL CHECK (mode IN ('Vessel', 'Truck', 'Train', 'Air', 'Courier')),
            origin_kind TEXT NOT NULL CHECK (origin_kind IN ('Vendor', 'Warehouse', 'Port', 'Centre')), origin TEXT NOT NULL CHECK (origin <> ''),
            destination_kind TEXT NOT NULL CHECK (destination_kind IN ('Vendor', 'Warehouse', 'Port', 'Centre')), destination TEXT NOT NULL CHECK (destination <> ''),
            state TEXT NOT NULL CHECK (state IN ('set', 'removed')),
            base REAL CHECK (base >= 0), per_ton REAL CHECK (per_ton >= 0),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL,
            CHECK ((state = 'set') = (base IS NOT NULL AND per_ton IS NOT NULL))
        ) STRICT;
        CREATE INDEX freight_rate_lane ON freight_rate (mode, origin_kind, origin, destination_kind, destination, id);
        CREATE TRIGGER freight_rate_no_update BEFORE UPDATE ON freight_rate BEGIN SELECT RAISE(ABORT, 'freight_rate is append-only'); END;
        CREATE TRIGGER freight_rate_no_delete BEFORE DELETE ON freight_rate BEGIN SELECT RAISE(ABORT, 'freight_rate is append-only'); END;
        CREATE TABLE freight_unit (
            id INTEGER PRIMARY KEY,
            mode TEXT NOT NULL CHECK (mode IN ('Vessel', 'Truck', 'Train', 'Air', 'Courier')),
            origin_kind TEXT NOT NULL CHECK (origin_kind IN ('Vendor', 'Warehouse', 'Port', 'Centre')), origin TEXT NOT NULL CHECK (origin <> ''),
            destination_kind TEXT NOT NULL CHECK (destination_kind IN ('Vendor', 'Warehouse', 'Port', 'Centre')), destination TEXT NOT NULL CHECK (destination <> ''),
            unit TEXT NOT NULL CHECK (unit <> ''),
            state TEXT NOT NULL CHECK (state IN ('set', 'removed')),
            price REAL CHECK (price > 0), kg REAL CHECK (kg > 0), litres REAL CHECK (litres > 0), length_m REAL CHECK (length_m > 0),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL,
            CHECK ((state = 'set') = (price IS NOT NULL AND kg IS NOT NULL AND litres IS NOT NULL)),
            CHECK (state = 'set' OR length_m IS NULL)
        ) STRICT;
        CREATE INDEX freight_unit_lane ON freight_unit (mode, origin_kind, origin, destination_kind, destination, unit, id);
        CREATE TRIGGER freight_unit_no_update BEFORE UPDATE ON freight_unit BEGIN SELECT RAISE(ABORT, 'freight_unit is append-only'); END;
        CREATE TRIGGER freight_unit_no_delete BEFORE DELETE ON freight_unit BEGIN SELECT RAISE(ABORT, 'freight_unit is append-only'); END;
        """;

    /// <summary>
    /// The thirty-eighth migration: the days a tariff holds (a lane may have one for each period, none overlapping), and where
    /// it came from. A tariff is then known by its lane, its unit and the day it holds from.
    /// </summary>
    public const string ValiditySchema = """
        ALTER TABLE freight_rate ADD COLUMN valid_from TEXT CHECK (valid_from GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]');
        ALTER TABLE freight_rate ADD COLUMN valid_to TEXT CHECK (valid_to GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]');
        ALTER TABLE freight_rate ADD COLUMN source TEXT NOT NULL DEFAULT 'entered' CHECK (source IN ('entered', 'imported'));
        ALTER TABLE freight_unit ADD COLUMN valid_from TEXT CHECK (valid_from GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]');
        ALTER TABLE freight_unit ADD COLUMN valid_to TEXT CHECK (valid_to GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]');
        ALTER TABLE freight_unit ADD COLUMN source TEXT NOT NULL DEFAULT 'entered' CHECK (source IN ('entered', 'imported'));
        """;

    /// <summary>
    /// The forty-fifth migration: the charges at nodes, by mode, node, kind of charge and basis, each for its period, and
    /// where it came from.
    /// </summary>
    public const string NodeSchema = """
        CREATE TABLE freight_node_charge (
            id INTEGER PRIMARY KEY,
            mode TEXT NOT NULL CHECK (mode IN ('Vessel', 'Truck', 'Train', 'Air', 'Courier')),
            node_kind TEXT NOT NULL CHECK (node_kind IN ('Vendor', 'Warehouse', 'Port', 'Centre')), node TEXT NOT NULL CHECK (node <> ''),
            kind TEXT NOT NULL CHECK (kind IN ('DomesticFreight', 'Customs', 'Devanning', 'Handling', 'Other')),
            basis TEXT NOT NULL CHECK (basis IN ('Shipment', 'ChargeableKg', 'GoodsValue', 'Miscellaneous')),
            valid_from TEXT CHECK (valid_from GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            valid_to TEXT CHECK (valid_to GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            state TEXT NOT NULL CHECK (state IN ('set', 'removed')),
            amount REAL CHECK (amount >= 0), kg_per_m3 REAL CHECK (kg_per_m3 > 0),
            source TEXT NOT NULL DEFAULT 'entered' CHECK (source IN ('entered', 'imported')),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL,
            CHECK ((state = 'set') = (amount IS NOT NULL)),
            CHECK (state = 'set' OR kg_per_m3 IS NULL)
        ) STRICT;
        CREATE INDEX freight_node_charge_of ON freight_node_charge (mode, node_kind, node, kind, basis, id);
        CREATE TRIGGER freight_node_charge_no_update BEFORE UPDATE ON freight_node_charge BEGIN SELECT RAISE(ABORT, 'freight_node_charge is append-only'); END;
        CREATE TRIGGER freight_node_charge_no_delete BEFORE DELETE ON freight_node_charge BEGIN SELECT RAISE(ABORT, 'freight_node_charge is append-only'); END;
        """;

    private const string Charge = "mode, node_kind, node, kind, basis";

    /// <summary>The forty-eighth migration: the lanes' transit days, each for its period, and where they came from.</summary>
    public const string TransitSchema = """
        CREATE TABLE freight_lane_transit (
            id INTEGER PRIMARY KEY,
            mode TEXT NOT NULL CHECK (mode IN ('Vessel', 'Truck', 'Train', 'Air', 'Courier')),
            origin_kind TEXT NOT NULL CHECK (origin_kind IN ('Vendor', 'Warehouse', 'Port', 'Centre')), origin TEXT NOT NULL CHECK (origin <> ''),
            destination_kind TEXT NOT NULL CHECK (destination_kind IN ('Vendor', 'Warehouse', 'Port', 'Centre')), destination TEXT NOT NULL CHECK (destination <> ''),
            valid_from TEXT CHECK (valid_from GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            valid_to TEXT CHECK (valid_to GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            state TEXT NOT NULL CHECK (state IN ('set', 'removed')),
            days REAL CHECK (days >= 0),
            source TEXT NOT NULL DEFAULT 'entered' CHECK (source IN ('entered', 'imported')),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL,
            CHECK ((state = 'set') = (days IS NOT NULL))
        ) STRICT;
        CREATE INDEX freight_lane_transit_of ON freight_lane_transit (mode, origin_kind, origin, destination_kind, destination, id);
        CREATE TRIGGER freight_lane_transit_no_update BEFORE UPDATE ON freight_lane_transit BEGIN SELECT RAISE(ABORT, 'freight_lane_transit is append-only'); END;
        CREATE TRIGGER freight_lane_transit_no_delete BEFORE DELETE ON freight_lane_transit BEGIN SELECT RAISE(ABORT, 'freight_lane_transit is append-only'); END;
        """;

    private const string Lane = "mode, origin_kind, origin, destination_kind, destination";

    private const string SameRate = "(b.mode, b.origin_kind, b.origin, b.destination_kind, b.destination) = (a.mode, a.origin_kind, a.origin, a.destination_kind, a.destination) AND b.valid_from IS a.valid_from";

    private readonly OverridesFile _file = new(path);

    /// <summary>The tariffs that are set, of every period.</summary>
    public FreightBook Now()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand rates = connection.Command($"""
            SELECT {Lane}, base, per_ton, set_by, set_at, valid_from, valid_to, source FROM freight_rate a
            WHERE state = 'set' AND id = (SELECT max(id) FROM freight_rate b WHERE {SameRate})
            ORDER BY {Lane}, valid_from
            """);
        using SqliteCommand units = connection.Command($"""
            SELECT {Lane}, unit, price, kg, litres, length_m, set_by, set_at, valid_from, valid_to, source FROM freight_unit a
            WHERE state = 'set' AND id = (SELECT max(id) FROM freight_unit b WHERE {SameRate} AND b.unit = a.unit)
            ORDER BY {Lane}, unit, valid_from
            """);
        using SqliteCommand charges = connection.Command($"""
            SELECT {Charge}, amount, kg_per_m3, set_by, set_at, valid_from, valid_to, source FROM freight_node_charge a
            WHERE state = 'set' AND id = (SELECT max(id) FROM freight_node_charge b
                WHERE (b.mode, b.node_kind, b.node, b.kind, b.basis) = (a.mode, a.node_kind, a.node, a.kind, a.basis) AND b.valid_from IS a.valid_from)
            ORDER BY {Charge}, valid_from
            """);
        using SqliteCommand transits = connection.Command($"""
            SELECT {Lane}, days, set_by, set_at, valid_from, valid_to, source FROM freight_lane_transit a
            WHERE state = 'set' AND id = (SELECT max(id) FROM freight_lane_transit b WHERE {SameRate})
            ORDER BY {Lane}, valid_from
            """);
        List<FreightTransit> days = transits.Rows(r => new FreightTransit(r.GetString(0), new(r.GetString(1), r.GetString(2)), new(r.GetString(3), r.GetString(4)), r.GetDouble(5),
            r.GetString(6), PlannersSql.Time(r.GetString(7)), Day(r, 8), Day(r, 9), r.GetString(10)));
        List<FreightNodeCharge> atNodes = charges.Rows(r => new FreightNodeCharge(r.GetString(0), new(r.GetString(1), r.GetString(2)), r.GetString(3), r.GetString(4), r.GetDouble(5),
            r.NumberOrNull(6), r.GetString(7), PlannersSql.Time(r.GetString(8)), Day(r, 9), Day(r, 10), r.GetString(11)));
        return new(
            rates.Rows(r => new FreightRate(r.GetString(0), new(r.GetString(1), r.GetString(2)), new(r.GetString(3), r.GetString(4)), r.GetDouble(5), r.GetDouble(6),
                r.GetString(7), PlannersSql.Time(r.GetString(8)), Day(r, 9), Day(r, 10), r.GetString(11))),
            units.Rows(r => new FreightUnit(r.GetString(0), new(r.GetString(1), r.GetString(2)), new(r.GetString(3), r.GetString(4)), r.GetString(5), r.GetDouble(6),
                r.GetDouble(7), r.GetDouble(8), r.NumberOrNull(9), r.GetString(10), PlannersSql.Time(r.GetString(11)), Day(r, 12), Day(r, 13), r.GetString(14))),
            atNodes, days);
    }

    /// <summary>Sets a lane's charge by quantity for its period, in the place of what it had for the same.</summary>
    public void Set(FreightRate rate, string by) => SetAll([rate], [], by);

    /// <summary>Sets a unit of a lane for its period, in the place of the one of that name for the same.</summary>
    public void Set(FreightUnit unit, string by) => SetAll([], [unit], by);

    /// <summary>Sets them all, or none: each as its own source says.</summary>
    public void SetAll(IEnumerable<FreightRate> rates, IEnumerable<FreightUnit> units, string by) => SetAll(rates, units, [], by);

    /// <summary>Sets them all, charges at nodes too, or none: each as its own source says.</summary>
    public void SetAll(IEnumerable<FreightRate> rates, IEnumerable<FreightUnit> units, IEnumerable<FreightNodeCharge> charges, string by) => SetAll(rates, units, charges, [], by);

    /// <summary>Sets them all, transit days too, or none: each as its own source says.</summary>
    public void SetAll(IEnumerable<FreightRate> rates, IEnumerable<FreightUnit> units, IEnumerable<FreightNodeCharge> charges, IEnumerable<FreightTransit> transits, string by)
    {
        string at = PlannersSql.Now();
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        foreach (FreightRate rate in rates)
            connection.Run($"""
                INSERT INTO freight_rate ({Lane}, state, base, per_ton, set_by, set_at, valid_from, valid_to, source)
                VALUES ($mode, $fk, $from, $tk, $to, 'set', $base, $ton, $by, $at, $valid, $until, $source)
                """,
                [.. Values(rate.Mode, rate.From, rate.To, rate.ValidFrom), ("$base", rate.Base), ("$ton", rate.PerTon), ("$by", by), ("$at", at),
                    ("$until", Text(rate.ValidTo)), ("$source", rate.Source)]);
        foreach (FreightUnit unit in units)
            connection.Run($"""
                INSERT INTO freight_unit ({Lane}, unit, state, price, kg, litres, length_m, set_by, set_at, valid_from, valid_to, source)
                VALUES ($mode, $fk, $from, $tk, $to, $unit, 'set', $price, $kg, $litres, $length, $by, $at, $valid, $until, $source)
                """,
                [.. Values(unit.Mode, unit.From, unit.To, unit.ValidFrom), ("$unit", unit.Unit), ("$price", unit.Price), ("$kg", unit.Kg), ("$litres", unit.Litres),
                    ("$length", unit.LengthM), ("$by", by), ("$at", at), ("$until", Text(unit.ValidTo)), ("$source", unit.Source)]);
        foreach (FreightTransit transit in transits)
            connection.Run($"""
                INSERT INTO freight_lane_transit ({Lane}, state, days, set_by, set_at, valid_from, valid_to, source)
                VALUES ($mode, $fk, $from, $tk, $to, 'set', $days, $by, $at, $valid, $until, $source)
                """,
                [.. Values(transit.Mode, transit.From, transit.To, transit.ValidFrom), ("$days", transit.Days), ("$by", by), ("$at", at), ("$until", Text(transit.ValidTo)),
                    ("$source", transit.Source)]);
        foreach (FreightNodeCharge charge in charges)
            connection.Run($"""
                INSERT INTO freight_node_charge ({Charge}, state, amount, kg_per_m3, set_by, set_at, valid_from, valid_to, source)
                VALUES ($mode, $nk, $node, $kind, $basis, 'set', $amount, $factor, $by, $at, $valid, $until, $source)
                """,
                [.. Values(charge.Mode, charge.Node, charge.Kind, charge.Basis, charge.ValidFrom), ("$amount", charge.Amount), ("$factor", charge.KgPerM3), ("$by", by), ("$at", at),
                    ("$until", Text(charge.ValidTo)), ("$source", charge.Source)]);
        transaction.Commit();
    }

    /// <summary>Removes a lane's charge by quantity of the period from <paramref name="validFrom"/>.</summary>
    public void RemoveRate(string mode, FreightNode from, FreightNode to, DateOnly? validFrom, string by)
    {
        using SqliteConnection connection = _file.Open();
        connection.Run($"INSERT INTO freight_rate ({Lane}, valid_from, state, set_by, set_at) VALUES ($mode, $fk, $from, $tk, $to, $valid, 'removed', $by, $at)",
            [.. Values(mode, from, to, validFrom), ("$by", by), ("$at", PlannersSql.Now())]);
    }

    /// <summary>Removes a unit of a lane of the period from <paramref name="validFrom"/>.</summary>
    public void RemoveUnit(string mode, FreightNode from, FreightNode to, string unit, DateOnly? validFrom, string by)
    {
        using SqliteConnection connection = _file.Open();
        connection.Run($"INSERT INTO freight_unit ({Lane}, unit, valid_from, state, set_by, set_at) VALUES ($mode, $fk, $from, $tk, $to, $unit, $valid, 'removed', $by, $at)",
            [.. Values(mode, from, to, validFrom), ("$unit", unit), ("$by", by), ("$at", PlannersSql.Now())]);
    }

    /// <summary>Removes a lane's transit days of the period from <paramref name="validFrom"/>.</summary>
    public void RemoveTransit(string mode, FreightNode from, FreightNode to, DateOnly? validFrom, string by)
    {
        using SqliteConnection connection = _file.Open();
        connection.Run($"INSERT INTO freight_lane_transit ({Lane}, valid_from, state, set_by, set_at) VALUES ($mode, $fk, $from, $tk, $to, $valid, 'removed', $by, $at)",
            [.. Values(mode, from, to, validFrom), ("$by", by), ("$at", PlannersSql.Now())]);
    }

    /// <summary>Removes a charge at a node of the period from <paramref name="validFrom"/>.</summary>
    public void RemoveCharge(string mode, FreightNode node, string kind, string basis, DateOnly? validFrom, string by)
    {
        using SqliteConnection connection = _file.Open();
        connection.Run($"INSERT INTO freight_node_charge ({Charge}, valid_from, state, set_by, set_at) VALUES ($mode, $nk, $node, $kind, $basis, $valid, 'removed', $by, $at)",
            [.. Values(mode, node, kind, basis, validFrom), ("$by", by), ("$at", PlannersSql.Now())]);
    }

    private static (string, object?)[] Values(string mode, FreightNode node, string kind, string basis, DateOnly? validFrom) =>
        [("$mode", mode), ("$nk", node.Kind), ("$node", node.Code), ("$kind", kind), ("$basis", basis), ("$valid", Text(validFrom))];

    private static (string, object?)[] Values(string mode, FreightNode from, FreightNode to, DateOnly? validFrom) =>
        [("$mode", mode), ("$fk", from.Kind), ("$from", from.Code), ("$tk", to.Kind), ("$to", to.Code), ("$valid", Text(validFrom))];

    private static string? Text(DateOnly? day) => day is DateOnly d ? PlannersSql.Text(d) : null;

    private static DateOnly? Day(SqliteDataReader r, int column) => r.IsDBNull(column) ? null : PlannersSql.Date(r.GetString(column));
}
