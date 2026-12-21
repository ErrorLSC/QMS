using Microsoft.Data.Sqlite;
using QMS.Core.Decisions;
using QMS.Core.Freight;

namespace QMS.Core.Shipments;

/// <summary>
/// The shipments of the planners' file: those sent by EDI, imported or entered, with their invoices and lines, and the
/// charges entered for any shipment, the ERP's too. A shipment sent again replaces the one of its number, its charges kept.
/// Amounts are kept exactly, in hundredths of their currency.
/// </summary>
public sealed class ShipmentStore(string path)
{
    /// <summary>The forty-fourth migration.</summary>
    public const string Schema = """
        CREATE TABLE shipment (
            shipment_no TEXT PRIMARY KEY CHECK (shipment_no <> ''),
            mode TEXT NOT NULL CHECK (mode IN ('Vessel', 'Truck', 'Train', 'Air', 'Courier')),
            origin_kind TEXT NOT NULL CHECK (origin_kind IN ('Vendor', 'Warehouse', 'Port', 'Centre')), origin TEXT NOT NULL CHECK (origin <> ''),
            destination_kind TEXT NOT NULL CHECK (destination_kind IN ('Vendor', 'Warehouse', 'Port', 'Centre')), destination TEXT NOT NULL CHECK (destination <> ''),
            port TEXT CHECK (port <> ''),
            shipped TEXT NOT NULL CHECK (shipped GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            arrived TEXT CHECK (arrived GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            delivered TEXT CHECK (delivered GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            net_kg REAL CHECK (net_kg >= 0), gross_kg REAL CHECK (gross_kg >= 0), litres REAL CHECK (litres >= 0),
            source TEXT NOT NULL CHECK (source IN ('edi', 'imported', 'entered')),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL
        ) STRICT;
        CREATE TABLE shipment_invoice (
            shipment_no TEXT NOT NULL REFERENCES shipment (shipment_no) ON DELETE CASCADE,
            invoice_no TEXT NOT NULL CHECK (invoice_no <> ''),
            invoice_date TEXT NOT NULL CHECK (invoice_date GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
            currency TEXT NOT NULL CHECK (currency GLOB '[A-Z][A-Z][A-Z]'),
            goods_value INTEGER CHECK (goods_value >= 0), freight INTEGER CHECK (freight >= 0),
            PRIMARY KEY (shipment_no, invoice_no)
        ) STRICT;
        CREATE TABLE shipment_line (
            shipment_no TEXT NOT NULL,
            invoice_no TEXT NOT NULL,
            ponum TEXT NOT NULL CHECK (ponum <> ''), poline TEXT NOT NULL CHECK (poline <> ''), item TEXT NOT NULL CHECK (item <> ''),
            quantity REAL NOT NULL CHECK (quantity > 0),
            PRIMARY KEY (shipment_no, invoice_no, ponum, poline),
            FOREIGN KEY (shipment_no, invoice_no) REFERENCES shipment_invoice (shipment_no, invoice_no) ON DELETE CASCADE
        ) STRICT;
        CREATE INDEX shipment_line_po ON shipment_line (ponum, poline);
        CREATE TABLE shipment_charge (
            id INTEGER PRIMARY KEY,
            shipment_no TEXT NOT NULL CHECK (shipment_no <> ''),
            kind TEXT NOT NULL CHECK (kind IN ('DomesticFreight', 'Customs', 'Devanning', 'Handling', 'Duty', 'Other')),
            currency TEXT NOT NULL CHECK (currency GLOB '[A-Z][A-Z][A-Z]'),
            amount INTEGER NOT NULL CHECK (amount >= 0),
            note TEXT CHECK (note <> ''),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL
        ) STRICT;
        CREATE INDEX shipment_charge_of ON shipment_charge (shipment_no, id);
        CREATE TABLE shipment_package (
            shipment_no TEXT NOT NULL CHECK (shipment_no <> ''),
            package_no TEXT NOT NULL CHECK (package_no <> ''),
            length_cm REAL CHECK (length_cm > 0), width_cm REAL CHECK (width_cm > 0), height_cm REAL CHECK (height_cm > 0),
            net_kg REAL CHECK (net_kg >= 0), gross_kg REAL CHECK (gross_kg >= 0),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL,
            PRIMARY KEY (shipment_no, package_no)
        ) STRICT;
        CREATE TABLE shipment_document (
            id INTEGER PRIMARY KEY,
            shipment_no TEXT NOT NULL CHECK (shipment_no <> ''),
            kind TEXT NOT NULL CHECK (kind IN ('Invoice', 'BillOfLading', 'AirWaybill', 'PackingList', 'CustomsDeclaration', 'Other')),
            reference TEXT CHECK (reference <> ''),
            link TEXT NOT NULL CHECK (link GLOB '?*:?*' AND lower(substr(link, 1, 11)) NOT GLOB 'javascript:*' AND lower(substr(link, 1, 9)) NOT GLOB 'vbscript:*'
                AND lower(substr(link, 1, 5)) NOT IN ('data:', 'blob:')),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL
        ) STRICT;
        CREATE INDEX shipment_document_of ON shipment_document (shipment_no, id);
        """;

    /// <summary>The forty-sixth migration: the weight the carrier charged a shipment by.</summary>
    public const string ChargeableSchema = """
        ALTER TABLE shipment ADD COLUMN chargeable_kg REAL CHECK (chargeable_kg >= 0);
        """;

    /// <summary>The forty-seventh migration: the containers a shipment went in, from its bill of lading.</summary>
    public const string ContainerSchema = """
        CREATE TABLE shipment_container (
            shipment_no TEXT NOT NULL CHECK (shipment_no <> ''),
            container_no TEXT NOT NULL CHECK (container_no <> ''),
            type TEXT NOT NULL CHECK (type <> ''),
            seal_no TEXT CHECK (seal_no <> ''),
            set_by TEXT NOT NULL CHECK (set_by <> ''),
            set_at TEXT NOT NULL,
            PRIMARY KEY (shipment_no, container_no)
        ) STRICT;
        """;

    /// <summary>What the change log keeps of the shipments: what was imported, entered and removed.</summary>
    public const string Area = "shipment";

    private const string Columns = "shipment_no, mode, origin_kind, origin, destination_kind, destination, port, shipped, arrived, delivered, net_kg, gross_kg, litres, source, set_by, set_at, chargeable_kg";

    private readonly OverridesFile _file = new(path);

    /// <summary>The shipments kept, by number.</summary>
    public List<Shipment> All()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand invoices = connection.Command("SELECT shipment_no, invoice_no, invoice_date, currency, goods_value, freight FROM shipment_invoice ORDER BY shipment_no, invoice_date, invoice_no");
        ILookup<string, ShipmentInvoice> invoiced = invoices.Rows(r => (No: r.GetString(0), Invoice: new ShipmentInvoice(r.GetString(1), PlannersSql.Date(r.GetString(2)), r.GetString(3),
            Amount(r.LongOrNull(4)), Amount(r.LongOrNull(5))))).ToLookup(x => x.No, x => x.Invoice);
        using SqliteCommand lines = connection.Command("SELECT shipment_no, invoice_no, ponum, poline, item, quantity FROM shipment_line ORDER BY shipment_no, invoice_no, ponum, poline");
        ILookup<string, ShipmentLine> lined = lines.Rows(r => (No: r.GetString(0), Line: new ShipmentLine(r.GetString(1), r.GetString(2), r.GetString(3), r.GetString(4), r.GetDouble(5))))
            .ToLookup(x => x.No, x => x.Line);
        using SqliteCommand shipments = connection.Command($"SELECT {Columns} FROM shipment ORDER BY shipment_no");
        return shipments.Rows(r => new Shipment(
            r.GetString(0), r.GetString(1), new(r.GetString(2), r.GetString(3)), new(r.GetString(4), r.GetString(5)), r.TextOrNull(6), PlannersSql.Date(r.GetString(7)),
            Day(r, 8), Day(r, 9), r.NumberOrNull(10), r.NumberOrNull(11), r.NumberOrNull(12), r.GetString(13), [.. invoiced[r.GetString(0)]], [.. lined[r.GetString(0)]],
            r.GetString(14), PlannersSql.Time(r.GetString(15)), r.NumberOrNull(16)));
    }

    /// <summary>The charges entered, of every shipment, the oldest first.</summary>
    public List<ShipmentCharge> Charges()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("SELECT id, shipment_no, kind, currency, amount, note, set_by, set_at FROM shipment_charge ORDER BY shipment_no, id");
        return command.Rows(r => new ShipmentCharge(r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetString(3), Amount(r.GetInt64(4))!.Value, r.TextOrNull(5), r.GetString(6),
            PlannersSql.Time(r.GetString(7))));
    }

    /// <summary>Keeps them all, or none, each in the place of the one of its number with its invoices and lines; their charges stay.</summary>
    public void SetAll(IReadOnlyCollection<Shipment> shipments, string by, string said)
    {
        string at = PlannersSql.Now();
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        connection.Run("PRAGMA defer_foreign_keys = ON");
        foreach (Shipment s in shipments)
        {
            connection.Run("DELETE FROM shipment_line WHERE shipment_no = $no", ("$no", s.ShipmentNo));
            connection.Run("DELETE FROM shipment_invoice WHERE shipment_no = $no", ("$no", s.ShipmentNo));
            connection.Run("DELETE FROM shipment WHERE shipment_no = $no", ("$no", s.ShipmentNo));
            connection.Run($"""
                INSERT INTO shipment ({Columns})
                VALUES ($no, $mode, $fk, $from, $tk, $to, $port, $shipped, $arrived, $delivered, $net, $gross, $litres, $source, $by, $at, $chargeable)
                """,
                ("$no", s.ShipmentNo), ("$mode", s.Mode), ("$fk", s.From.Kind), ("$from", s.From.Code), ("$tk", s.To.Kind), ("$to", s.To.Code), ("$port", s.Port),
                ("$shipped", PlannersSql.Text(s.Shipped)), ("$arrived", Text(s.Arrived)), ("$delivered", Text(s.Delivered)), ("$net", s.NetKg), ("$gross", s.GrossKg),
                ("$litres", s.Litres), ("$source", s.Source), ("$by", by), ("$at", at), ("$chargeable", s.ChargeableKg));
            foreach (ShipmentInvoice i in s.Invoices)
                connection.Run("""
                    INSERT INTO shipment_invoice (shipment_no, invoice_no, invoice_date, currency, goods_value, freight)
                    VALUES ($no, $invoice, $date, $currency, $goods, $freight)
                    """,
                    ("$no", s.ShipmentNo), ("$invoice", i.InvoiceNo), ("$date", PlannersSql.Text(i.InvoiceDate)), ("$currency", i.Currency), ("$goods", Hundredths(i.GoodsValue)),
                    ("$freight", Hundredths(i.Freight)));
            foreach (ShipmentLine l in s.Lines)
                connection.Run("""
                    INSERT INTO shipment_line (shipment_no, invoice_no, ponum, poline, item, quantity)
                    VALUES ($no, $invoice, $po, $line, $item, $quantity)
                    """,
                    ("$no", s.ShipmentNo), ("$invoice", l.InvoiceNo), ("$po", l.PONUM), ("$line", l.POLINE), ("$item", l.ITEMNUM), ("$quantity", l.Quantity));
        }
        ChangeLog.Note(connection, Area, said, by);
        transaction.Commit();
    }

    /// <summary>The packing lists: each shipment's packages (of one only, where it is named), by number.</summary>
    public List<ShipmentPackage> Packages(string? shipmentNo = null)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("""
            SELECT shipment_no, package_no, length_cm, width_cm, height_cm, net_kg, gross_kg FROM shipment_package
            WHERE $no IS NULL OR shipment_no = $no ORDER BY shipment_no, length(package_no), package_no
            """, ("$no", shipmentNo));
        return command.Rows(r => new ShipmentPackage(r.GetString(0), r.GetString(1), r.NumberOrNull(2), r.NumberOrNull(3), r.NumberOrNull(4), r.NumberOrNull(5), r.NumberOrNull(6)));
    }

    /// <summary>The containers of the shipments (of one only, where it is named).</summary>
    public List<ShipmentContainer> Containers(string? shipmentNo = null)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("""
            SELECT shipment_no, container_no, type, seal_no FROM shipment_container WHERE $no IS NULL OR shipment_no = $no ORDER BY shipment_no, container_no
            """, ("$no", shipmentNo));
        return command.Rows(r => new ShipmentContainer(r.GetString(0), r.GetString(1), r.GetString(2), r.TextOrNull(3)));
    }

    /// <summary>Keeps the containers of the shipments named, all or none, each in the place of what that shipment had.</summary>
    public void SetContainers(IReadOnlyCollection<ShipmentContainer> containers, string by, string said)
    {
        string at = PlannersSql.Now();
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        foreach (string no in containers.Select(c => c.ShipmentNo).Distinct())
            connection.Run("DELETE FROM shipment_container WHERE shipment_no = $no", ("$no", no));
        foreach (ShipmentContainer c in containers)
            connection.Run("INSERT INTO shipment_container (shipment_no, container_no, type, seal_no, set_by, set_at) VALUES ($no, $container, $type, $seal, $by, $at)",
                ("$no", c.ShipmentNo), ("$container", c.ContainerNo), ("$type", c.Type), ("$seal", c.SealNo), ("$by", by), ("$at", at));
        ChangeLog.Note(connection, Area, said, by);
        transaction.Commit();
    }

    /// <summary>How many packages each shipment's packing list has.</summary>
    public Dictionary<string, int> PackageCounts()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("SELECT shipment_no, count(*) FROM shipment_package GROUP BY shipment_no");
        return command.Rows(r => (r.GetString(0), r.GetInt32(1))).ToDictionary(x => x.Item1, x => x.Item2);
    }

    /// <summary>Keeps the packing lists of the shipments named, all or none, each in the place of what that shipment had.</summary>
    public void SetPackages(IReadOnlyCollection<ShipmentPackage> packages, string by, string said)
    {
        string at = PlannersSql.Now();
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        foreach (string no in packages.Select(p => p.ShipmentNo).Distinct())
            connection.Run("DELETE FROM shipment_package WHERE shipment_no = $no", ("$no", no));
        foreach (ShipmentPackage p in packages)
            connection.Run("""
                INSERT INTO shipment_package (shipment_no, package_no, length_cm, width_cm, height_cm, net_kg, gross_kg, set_by, set_at)
                VALUES ($no, $package, $l, $w, $h, $net, $gross, $by, $at)
                """,
                ("$no", p.ShipmentNo), ("$package", p.PackageNo), ("$l", p.LengthCm), ("$w", p.WidthCm), ("$h", p.HeightCm), ("$net", p.NetKg), ("$gross", p.GrossKg),
                ("$by", by), ("$at", at));
        ChangeLog.Note(connection, Area, said, by);
        transaction.Commit();
    }

    /// <summary>The links to the shipments' documents, by shipment, the oldest first.</summary>
    public List<ShipmentDocument> Documents()
    {
        using SqliteConnection connection = _file.Open();
        using SqliteCommand command = connection.Command("SELECT id, shipment_no, kind, reference, link, set_by, set_at FROM shipment_document ORDER BY shipment_no, id");
        return command.Rows(r => new ShipmentDocument(r.GetInt64(0), r.GetString(1), r.GetString(2), r.TextOrNull(3), r.GetString(4), r.GetString(5), PlannersSql.Time(r.GetString(6))));
    }

    /// <summary>Adds a link to a document of a shipment; its id.</summary>
    public long AddDocument(string shipmentNo, string kind, string? reference, string link, string by)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        using SqliteCommand insert = connection.Command("""
            INSERT INTO shipment_document (shipment_no, kind, reference, link, set_by, set_at) VALUES ($no, $kind, $reference, $link, $by, $at) RETURNING id
            """,
            ("$no", shipmentNo), ("$kind", kind), ("$reference", reference), ("$link", link), ("$by", by), ("$at", PlannersSql.Now()));
        long id = (long)insert.ExecuteScalar()!;
        ChangeLog.Note(connection, Area, $"Document {id} linked to shipment {shipmentNo}: {kind} {link}.", by);
        transaction.Commit();
        return id;
    }

    /// <summary>Removes a link to a document; whether there was one of that id.</summary>
    public bool RemoveDocument(long id, string by)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        using SqliteCommand found = connection.Command("SELECT shipment_no, kind, link FROM shipment_document WHERE id = $id", ("$id", id));
        if (found.Rows(r => $"Document {id} unlinked from shipment {r.GetString(0)}: {r.GetString(1)} {r.GetString(2)}.") is not [string what]) return false;
        connection.Run("DELETE FROM shipment_document WHERE id = $id", ("$id", id));
        ChangeLog.Note(connection, Area, what, by);
        transaction.Commit();
        return true;
    }

    /// <summary>Adds a charge to a shipment; its id.</summary>
    public long AddCharge(string shipmentNo, string kind, string currency, decimal amount, string? note, string by)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        using SqliteCommand insert = connection.Command("""
            INSERT INTO shipment_charge (shipment_no, kind, currency, amount, note, set_by, set_at) VALUES ($no, $kind, $currency, $amount, $note, $by, $at) RETURNING id
            """,
            ("$no", shipmentNo), ("$kind", kind), ("$currency", currency), ("$amount", Hundredths(amount)), ("$note", note), ("$by", by), ("$at", PlannersSql.Now()));
        long id = (long)insert.ExecuteScalar()!;
        ChangeLog.Note(connection, Area, $"Charge {id} added to shipment {shipmentNo}: {kind} {amount:0.##} {currency}.", by);
        transaction.Commit();
        return id;
    }

    /// <summary>Adds charges and links to documents at once, as another system hands them over; nothing is logged of each.</summary>
    public void AddAll(IEnumerable<(string ShipmentNo, string Kind, string Currency, decimal Amount)> charges, IEnumerable<(string ShipmentNo, string Kind, string Link)> documents, string by)
    {
        string at = PlannersSql.Now();
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        foreach (var c in charges)
            connection.Run("INSERT INTO shipment_charge (shipment_no, kind, currency, amount, set_by, set_at) VALUES ($no, $kind, $currency, $amount, $by, $at)",
                ("$no", c.ShipmentNo), ("$kind", c.Kind), ("$currency", c.Currency), ("$amount", Hundredths(c.Amount)), ("$by", by), ("$at", at));
        foreach (var d in documents)
            connection.Run("INSERT INTO shipment_document (shipment_no, kind, link, set_by, set_at) VALUES ($no, $kind, $link, $by, $at)",
                ("$no", d.ShipmentNo), ("$kind", d.Kind), ("$link", d.Link), ("$by", by), ("$at", at));
        ChangeLog.Note(connection, Area, "Charges and document links added at once.", by);
        transaction.Commit();
    }

    /// <summary>Removes a charge; whether there was one of that id.</summary>
    public bool RemoveCharge(long id, string by)
    {
        using SqliteConnection connection = _file.Open();
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        using SqliteCommand found = connection.Command("SELECT shipment_no, kind, currency, amount FROM shipment_charge WHERE id = $id", ("$id", id));
        if (found.Rows(r => $"Charge {id} removed from shipment {r.GetString(0)}: {r.GetString(1)} {Amount(r.GetInt64(3)):0.##} {r.GetString(2)}.") is not [string what]) return false;
        connection.Run("DELETE FROM shipment_charge WHERE id = $id", ("$id", id));
        ChangeLog.Note(connection, Area, what, by);
        transaction.Commit();
        return true;
    }

    /// <summary>What was imported, entered and removed, the newest first.</summary>
    public List<ChangeEntry> Changes() => ChangeLog.Of(_file, Area);

    /// <summary>An amount in hundredths of its currency: one with finer fractions is refused before it comes here.</summary>
    private static long? Hundredths(decimal? amount) => amount is decimal a ? decimal.ToInt64(a * 100) : null;

    private static decimal? Amount(long? hundredths) => hundredths is long h ? h / 100m : null;

    private static string? Text(DateOnly? day) => day is DateOnly d ? PlannersSql.Text(d) : null;

    private static DateOnly? Day(SqliteDataReader r, int column) => r.IsDBNull(column) ? null : PlannersSql.Date(r.GetString(column));
}
