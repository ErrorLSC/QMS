using QMS.Core.Decisions;
using QMS.Core.Fcl;
using QMS.Core.Freight;

namespace QMS.Core.Shipments;

/// <summary>
/// A PO line of a settled loading, as it went: the week agreed (the agreement in force when it shipped, else the last), and
/// the sea shipment that took it, if any; <paramref name="DaysLate"/> after the agreed week's end (negative: before its
/// start), zero within it. Null shipment: not shipped by the latest shipment known.
/// </summary>
public sealed record LoadingLineActual(
    string PONUM, string POLINE, string VendorCode, DateOnly AgreedWeek, string AgreedBy, string? ShipmentNo, string? ShippedLine, DateOnly? Shipped, double? Quantity)
{
    public int? DaysLate => Shipped is DateOnly s ? s < AgreedWeek ? s.DayNumber - AgreedWeek.DayNumber : Math.Max(0, s.DayNumber - AgreedWeek.AddDays(6).DayNumber) : null;
}

/// <summary>
/// A sailing settled with a vendor (its lines agreed for a week) against the shipments that took them: what the plan of
/// <paramref name="PlanDay"/> (the latest published before the week) had the sailing at, and what the shipments came to,
/// freight and charges at the port in yen; and the containers planned against those the bills of lading list (none
/// where the shipments went LCL or their containers are not recorded).
/// <paramref name="NotShipped"/>: lines not shipped though the week is over; <paramref name="Pending"/>: its week is not.
/// </summary>
public sealed record SailingActual(
    string VendorCode, DateOnly Week, int Lines, int ShippedInWeek, int ShippedLate, int ShippedEarly, int NotShipped, int Pending, DateOnly? PlanDay, double? PlannedLinesKg,
    long? PlannedContainers, double? PlannedSailingKg, double? PlannedFreight, IReadOnlyList<string> Shipments, double? ActualKg, double? ActualFreightYen, double? ActualPortYen,
    string? PlannedMix = null, int? ActualContainers = null, string? ActualMix = null);

/// <summary>A sea shipment's lines no loading was settled for.</summary>
public sealed record UnplannedShipment(string ShipmentNo, string VendorCode, DateOnly Shipped, int Lines, int Unplanned);

/// <summary>The settled loadings against the sea shipments, up to the latest shipment known.</summary>
public sealed record LoadingComparison(DateOnly AsOf, IReadOnlyList<SailingActual> Sailings, IReadOnlyList<LoadingLineActual> Lines, IReadOnlyList<UnplannedShipment> Unplanned);

/// <summary>
/// Loading is the plan of shipments, the shipments what went: the lines agreed with the vendors for a week, by PO line,
/// against the sea shipments whose invoices list them. A line split on shipping ("3-2") is the line agreed ("3").
/// </summary>
public static class LoadingActuals
{
    /// <summary>A shipped line's own number, or that of the line it was split from: "3-2" is of "3".</summary>
    public static string Base(string poline) => poline.Split('-')[0];

    /// <param name="plans">The published plans' open PO lines (CONSOLIDATION_OPEN_PO), of every day.</param>
    /// <param name="vendors">Each PO's vendor, as the import has it, for lines no plan or shipment names.</param>
    public static LoadingComparison Of(
        IReadOnlyList<LoadingEvent> history, IReadOnlyList<Shipment> shipments, IReadOnlyList<ActualShipment> actuals, IReadOnlyList<OpenCargoLine> plans,
        IReadOnlyDictionary<string, string> vendors, DateOnly asOf)
    {
        Shipment[] sea = [.. shipments.Where(s => s.Mode == FreightModes.Vessel && s.Shipped <= asOf)];
        // Each PO line shipped: the shipment and its line, the first that took it (a line split goes on several).
        var shipped = (
            from s in sea
            from l in s.Lines
            group (Shipment: s, Line: l) by (l.PONUM, Base(l.POLINE)) into g
            select g).ToDictionary(g => g.Key, g => g.OrderBy(x => x.Shipment.Shipped).ToList());
        Dictionary<string, ActualShipment> actual = actuals.ToDictionary(a => a.ShipmentNo);
        ILookup<(string, string), LoadingEvent> said = history.ToLookup(e => (e.PONUM, Base(e.POLINE)));

        List<LoadingLineActual> lines = [];
        foreach (IGrouping<(string, string), LoadingEvent> line in said)
        {
            var went = shipped.GetValueOrDefault(line.Key);
            DateOnly? first = went?[0].Shipment.Shipped;
            // The word in force when it shipped, else the last: agreed for a week, or not a loading of any.
            LoadingEvent? word = line.Where(e => first == null || DateOnly.FromDateTime(e.SetAt) <= first).LastOrDefault();
            if (word is not { State: LoadingEvent.Agreed, ShipWeekStart: DateOnly week }) continue;
            string vendor = went?[0].Shipment.From.Code ?? plans.FirstOrDefault(p => p.PONUM == line.Key.Item1 && Base(p.POLINE) == line.Key.Item2)?.VendorCode
                ?? vendors.GetValueOrDefault(line.Key.Item1) ?? "";
            if (went == null)
            {
                lines.Add(new(line.Key.Item1, word.POLINE, vendor, week, word.SetBy, null, null, null, null));
                continue;
            }
            foreach (var (s, l) in went) lines.Add(new(line.Key.Item1, word.POLINE, vendor, week, word.SetBy, s.ShipmentNo, l.POLINE, s.Shipped, l.Quantity));
        }

        List<SailingActual> sailings = [];
        foreach (var sailing in lines.GroupBy(l => (l.VendorCode, l.AgreedWeek)).OrderBy(g => g.Key.AgreedWeek).ThenBy(g => g.Key.VendorCode, StringComparer.Ordinal))
        {
            var keys = sailing.GroupBy(l => (l.PONUM, l.POLINE)).ToList();
            // The plan the sailing was settled by: the latest published before its week, its rows of these lines.
            DateOnly? day = plans.Where(p => p.CalcDate < sailing.Key.AgreedWeek).Select(p => (DateOnly?)p.CalcDate).Max();
            OpenCargoLine[] planned = day == null ? [] : [.. plans.Where(p => p.CalcDate == day && keys.Any(k => k.Key.PONUM == p.PONUM && Base(k.Key.POLINE) == Base(p.POLINE)))];
            OpenCargoLine? week = planned.FirstOrDefault(p => p.ShipWeekStart == sailing.Key.AgreedWeek);
            string[] nos = [.. sailing.Where(l => l.ShipmentNo != null).Select(l => l.ShipmentNo!).Distinct().Order(StringComparer.Ordinal)];
            ActualShipment[] went = [.. nos.Select(n => actual.GetValueOrDefault(n)).OfType<ActualShipment>()];
            int Count(Func<LoadingLineActual, bool> which) => keys.Count(k => which(k.OrderBy(l => l.Shipped).First()));
            sailings.Add(new(sailing.Key.VendorCode, sailing.Key.AgreedWeek, keys.Count,
                Count(l => l.DaysLate == 0), Count(l => l.DaysLate > 0), Count(l => l.DaysLate < 0),
                Count(l => l.Shipped == null && l.AgreedWeek.AddDays(7) <= asOf), Count(l => l.Shipped == null && l.AgreedWeek.AddDays(7) > asOf),
                day, planned.Length > 0 ? planned.Sum(p => p.Kg) : null, week?.WeekContainers, week?.WeekKg, week?.WeekFreight, nos,
                went.Length > 0 ? ShipmentActuals.Sum(went.Select(a => a.GrossKg)) : null,
                went.Length > 0 ? ShipmentActuals.Sum(went.Select(a => a.FreightYen)) : null,
                went.Length > 0 ? ShipmentActuals.Sum(went.Select(a => a.Billed ? a.ChargesYen.Where(c => ChargeKinds.IsLogistics(c.Key)).Sum(c => c.Value) : null)) : null,
                week?.WeekContainerMix, went.Length > 0 ? went.Sum(a => a.Containers.Count) : null, ContainerMix.Of(went.SelectMany(a => a.Containers))));
        }

        HashSet<(string, string)> agreed = [.. lines.Select(l => (l.PONUM, Base(l.POLINE)))];
        List<UnplannedShipment> unplanned = [..
            from s in sea
            where s.Lines.Count > 0
            let off = s.Lines.Count(l => !agreed.Contains((l.PONUM, Base(l.POLINE))))
            where off > 0
            orderby s.Shipped descending, s.ShipmentNo
            select new UnplannedShipment(s.ShipmentNo, s.From.Code, s.Shipped, s.Lines.Count, off)];
        return new(asOf, sailings, lines, unplanned);
    }
}
