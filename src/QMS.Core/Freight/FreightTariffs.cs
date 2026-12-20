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

/// <summary>
/// A charge by quantity on a lane, a leg of the network from one node to another: <paramref name="Base"/> a shipment and
/// <paramref name="PerTon"/> a revenue ton (the tonnes or the cubic metres, whichever is more). LCL, parcels, groupage and
/// consolidated air are charged so. Yen.
/// </summary>
public sealed record FreightRate(string Mode, FreightNode From, FreightNode To, double Base, double PerTon, string SetBy = "", DateTime SetAt = default);

/// <summary>
/// A unit chartered whole on a lane, at <paramref name="Price"/> a trip full or not: a container, a truck, a railway container,
/// an aircraft. It carries up to <paramref name="Kg"/> kilograms and <paramref name="Litres"/> litres, and goods up to
/// <paramref name="LengthM"/> metres long where that is known. Yen.
/// </summary>
public sealed record FreightUnit(
    string Mode, FreightNode From, FreightNode To, string Unit, double Price, double Kg, double Litres, double? LengthM = null, string SetBy = "", DateTime SetAt = default);

/// <summary>
/// The freight tariffs the planners keep: the charges by quantity of each lane, and the units it charters. Where a lane has
/// no tariff of its own, the nearest lane between any nodes of the same kinds stands for it.
/// </summary>
public sealed record FreightBook(IReadOnlyList<FreightRate> Rates, IReadOnlyList<FreightUnit> Units)
{
    public static readonly FreightBook Empty = new([], []);

    public bool IsEmpty => Rates.Count == 0 && Units.Count == 0;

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

/// <summary>The freight tariffs in the planners' file: set, changed and removed by lane, every change kept.</summary>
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

    private const string Lane = "mode, origin_kind, origin, destination_kind, destination";

    private readonly OverridesFile _file = new(path);

    /// <summary>The tariffs that hold now.</summary>
    public FreightBook Now()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand rates = connection.Command($"""
            SELECT {Lane}, base, per_ton, set_by, set_at FROM freight_rate a
            WHERE state = 'set' AND id = (SELECT max(id) FROM freight_rate b WHERE ({Lane}) = (a.mode, a.origin_kind, a.origin, a.destination_kind, a.destination))
            ORDER BY {Lane}
            """);
        using SqliteCommand units = connection.Command($"""
            SELECT {Lane}, unit, price, kg, litres, length_m, set_by, set_at FROM freight_unit a
            WHERE state = 'set' AND id = (SELECT max(id) FROM freight_unit b WHERE ({Lane}, unit) = (a.mode, a.origin_kind, a.origin, a.destination_kind, a.destination, a.unit))
            ORDER BY {Lane}, unit
            """);
        return new(
            rates.Rows(r => new FreightRate(r.GetString(0), new(r.GetString(1), r.GetString(2)), new(r.GetString(3), r.GetString(4)), r.GetDouble(5), r.GetDouble(6),
                r.GetString(7), PlannersSql.Time(r.GetString(8)))),
            units.Rows(r => new FreightUnit(r.GetString(0), new(r.GetString(1), r.GetString(2)), new(r.GetString(3), r.GetString(4)), r.GetString(5), r.GetDouble(6),
                r.GetDouble(7), r.GetDouble(8), r.NumberOrNull(9), r.GetString(10), PlannersSql.Time(r.GetString(11)))));
    }

    /// <summary>Sets a lane's charge by quantity, in the place of what it had.</summary>
    public void Set(FreightRate rate, string by)
    {
        using SqliteConnection connection = _file.Open();
        connection.Run($"INSERT INTO freight_rate ({Lane}, state, base, per_ton, set_by, set_at) VALUES ($mode, $fk, $from, $tk, $to, 'set', $base, $ton, $by, $at)",
            [.. Values(rate.Mode, rate.From, rate.To), ("$base", rate.Base), ("$ton", rate.PerTon), ("$by", by), ("$at", PlannersSql.Now())]);
    }

    /// <summary>Sets a unit of a lane, in the place of the one of that name.</summary>
    public void Set(FreightUnit unit, string by)
    {
        using SqliteConnection connection = _file.Open();
        connection.Run($"""
            INSERT INTO freight_unit ({Lane}, unit, state, price, kg, litres, length_m, set_by, set_at)
            VALUES ($mode, $fk, $from, $tk, $to, $unit, 'set', $price, $kg, $litres, $length, $by, $at)
            """,
            [.. Values(unit.Mode, unit.From, unit.To), ("$unit", unit.Unit), ("$price", unit.Price), ("$kg", unit.Kg), ("$litres", unit.Litres), ("$length", unit.LengthM),
                ("$by", by), ("$at", PlannersSql.Now())]);
    }

    /// <summary>Removes a lane's charge by quantity.</summary>
    public void RemoveRate(string mode, FreightNode from, FreightNode to, string by)
    {
        using SqliteConnection connection = _file.Open();
        connection.Run($"INSERT INTO freight_rate ({Lane}, state, set_by, set_at) VALUES ($mode, $fk, $from, $tk, $to, 'removed', $by, $at)",
            [.. Values(mode, from, to), ("$by", by), ("$at", PlannersSql.Now())]);
    }

    /// <summary>Removes a unit of a lane.</summary>
    public void RemoveUnit(string mode, FreightNode from, FreightNode to, string unit, string by)
    {
        using SqliteConnection connection = _file.Open();
        connection.Run($"INSERT INTO freight_unit ({Lane}, unit, state, set_by, set_at) VALUES ($mode, $fk, $from, $tk, $to, $unit, 'removed', $by, $at)",
            [.. Values(mode, from, to), ("$unit", unit), ("$by", by), ("$at", PlannersSql.Now())]);
    }

    private static (string, object?)[] Values(string mode, FreightNode from, FreightNode to) =>
        [("$mode", mode), ("$fk", from.Kind), ("$from", from.Code), ("$tk", to.Kind), ("$to", to.Code)];
}
