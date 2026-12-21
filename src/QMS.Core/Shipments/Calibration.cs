using Polars.CSharp.Linq;
using QMS.Core.Freight;
using QMS.Core.LeadTime;

namespace QMS.Core.Shipments;

/// <summary>
/// What the charges entered at a port of a mode come to for a kind, against what the shipments of the window were charged:
/// the mean a shipment, the line through amount against chargeable weight (base and per kg, neither below zero; null with
/// fewer than three shipments or one weight), and the tariff's amount for the same shipments (null where none is entered).
/// </summary>
public sealed record PortChargeCalibration(
    string Mode, string Port, string Kind, int Shipments, double ActualYen, double MeanYen, double? FitBase, double? FitPerKg, double? RSquare, double? TariffYen)
{
    /// <summary>How far the tariff is from the actuals, a share of them; null without one, or without actuals.</summary>
    public double? Gap => TariffYen is double t && ActualYen > 0 ? t / ActualYen - 1 : null;

    /// <summary>A tariff charges what none of the shipments was charged.</summary>
    public bool Unbilled => ActualYen == 0 && TariffYen > 0;
}

/// <summary>
/// What a lane's international freight came to on the shipments of the window, and its fit (base and per chargeable kg);
/// with the tariff by quantity the lane has, the same shipments priced by it (null where none, or a shipment it cannot price).
/// </summary>
public sealed record LaneCalibration(
    string Mode, FreightNode From, FreightNode To, int Shipments, double ActualYen, double? FitBase, double? FitPerKg, double? RSquare, double? TariffYen)
{
    public double? Gap => TariffYen is double t && ActualYen > 0 ? t / ActualYen - 1 : null;

    /// <summary>Whether the fit explains the shipments well enough to be adopted as the lane's tariff.</summary>
    public bool Adoptable => FitBase != null && FitPerKg != null && RSquare >= Calibration.AdoptRSquare;
}

/// <summary>The days of a lane's legs: from leaving to reaching the port, and from the port to the delivery; medians and 90th percentiles.</summary>
public sealed record LegCalibration(string Mode, FreightNode From, string Port, int Shipments, double? ToPortMedian, double? ToPortP90, double? OnMedian, double? OnP90,
    double? ToPortQ60 = null, double? OnQ60 = null);

/// <summary>What the shipments of a window say, against the tariffs of its last day.</summary>
public sealed record CalibrationResult(DateOnly From, DateOnly To, IReadOnlyList<PortChargeCalibration> Ports, IReadOnlyList<LaneCalibration> Lanes, IReadOnlyList<LegCalibration> Legs);

/// <summary>
/// The tariffs, the charges at ports and the legs' days as the actual shipments have them (<see cref="DerivedCharges"/>
/// planned where none is entered; the rest shown beside the tariffs, for a manager to adopt).
/// </summary>
public static class Calibration
{
    /// <summary>The shipments of the year to the day calibration looks at.</summary>
    public const int WindowDays = 365;

    /// <summary>Fewer shipments than this calibrate nothing.</summary>
    public const int Least = 3;

    /// <summary>A tariff further than this from the actuals, either way, is to be looked at.</summary>
    public const double Gap = 0.2;

    /// <summary>A lane's fit explaining less of its shipments' freight than this (R²) is shown, not adopted.</summary>
    public const double AdoptRSquare = 0.5;

    /// <summary>
    /// The charges at the port the warehouses share a sea shipment of the window met, by kind, as planning takes them where
    /// no tariff has one: the mean a shipment of those billed (a kind not entered for one counted as nothing), marked
    /// derived; none with fewer than <see cref="Least"/> billed or a charge whose rate is not known.
    /// </summary>
    public static List<FreightNodeCharge> DerivedCharges(IEnumerable<ActualShipment> actuals, DateOnly asOf)
    {
        ActualShipment[] billed = [.. InWindow(actuals, asOf).Where(a => a.Mode == FreightModes.Vessel && a.Port == FreightNode.SharedPort.Code && a.Billed)];
        if (billed.Length < Least || billed.Any(a => a.ChargesYen.Values.Any(v => v == null))) return [];
        return [.. ChargeKinds.All.Where(ChargeKinds.IsLogistics)
            .Select(kind => (kind, mean: billed.Average(a => a.ChargesYen.GetValueOrDefault(kind) ?? 0)))
            .Where(k => k.mean > 0)
            .Select(k => new FreightNodeCharge(FreightModes.Vessel, FreightNode.SharedPort, k.kind, ChargeBases.Shipment, Math.Round(k.mean), Source: FreightSources.Derived))];
    }

    /// <summary>
    /// The book a run of <paramref name="asOf"/> plans with: the tariffs, and where they give the port no sea charge a
    /// shipment, the charges derived from the shipments up to that day.
    /// </summary>
    public static FreightBook Freight(FreightBook tariffs, IEnumerable<ActualShipment> actuals, DateOnly asOf)
    {
        if (tariffs.On(asOf).ShipmentCharge(FreightModes.Vessel, FreightNode.SharedPort) != null) return tariffs;
        List<FreightNodeCharge> derived = DerivedCharges(actuals, asOf);
        return derived.Count == 0 ? tariffs : tariffs with { NodeCharges = [.. tariffs.Charges, .. derived] };
    }

    /// <summary>
    /// <see cref="Freight(FreightBook, IEnumerable{ActualShipment}, DateOnly)"/> of the shipments the planners' file keeps and
    /// the ERP's freight invoices of the import: these are read only where the tariffs give the port no sea charge a
    /// shipment and charges are entered at all.
    /// </summary>
    public static FreightBook Freight(FreightBook tariffs, KeptShipments kept, Storage.ITableStore store, DateOnly asOf)
    {
        if (!kept.Charges.Any(c => ChargeKinds.IsLogistics(c.Kind)) || tariffs.On(asOf).ShipmentCharge(FreightModes.Vessel, FreightNode.SharedPort) != null) return tariffs;
        using Storage.Sources source = new(store);
        List<Shipment> all = ShipmentActuals.Merge(kept.Shipments, source.Invoices().ToList(), source.VendorCodes().ToList());
        return Freight(tariffs, ShipmentActuals.Of(all, kept, new SpotRates(source.Rates().ToList())), asOf);
    }

    /// <summary>What the shipments of the year to <paramref name="asOf"/> say of the ports, the lanes and the legs, against the tariffs of that day.</summary>
    public static CalibrationResult Of(IEnumerable<ActualShipment> actuals, FreightBook tariffs, DateOnly asOf)
    {
        ActualShipment[] window = [.. InWindow(actuals, asOf)];
        FreightBook day = tariffs.On(asOf);
        return new(asOf.AddDays(-WindowDays + 1), asOf, Ports(window, day), Lanes(window, day), Legs(window));
    }

    private static IEnumerable<ActualShipment> InWindow(IEnumerable<ActualShipment> actuals, DateOnly asOf) =>
        actuals.Where(a => a.Shipped <= asOf && a.Shipped > asOf.AddDays(-WindowDays));

    private static List<PortChargeCalibration> Ports(ActualShipment[] window, FreightBook day)
    {
        ActualShipment[] billed = [.. window.Where(a => a.Port != null && a.Billed && a.ChargesYen.Values.All(v => v != null))];
        var amounts = (
            from a in billed
            from kind in ChargeKinds.All.Where(ChargeKinds.IsLogistics)
            select (a.Mode, Port: a.Port!, Kind: kind, Shipment: a, Yen: a.ChargesYen.GetValueOrDefault(kind) ?? 0)).ToList();
        Dictionary<(string, string, string), FreightFit> fits = Fit(amounts.Select(x => (Key: x.Kind, To: x.Port, x.Mode, Kg: x.Shipment.Charged, x.Yen)));
        return [..
            from x in amounts
            group x by (x.Mode, x.Port, x.Kind) into g
            where g.Count() >= Least
            let fit = fits.GetValueOrDefault((g.Key.Kind, g.Key.Port, g.Key.Mode))
            let tariff = Priced(g.Select(x => x.Shipment), s => Charge(day, s, g.Key.Kind))
            // A kind none was charged shows only where a tariff charges it.
            where g.Sum(x => x.Yen) > 0 || tariff > 0
            orderby g.Key.Mode, g.Key.Port, g.Key.Kind
            select new PortChargeCalibration(g.Key.Mode, g.Key.Port, g.Key.Kind, g.Count(), g.Sum(x => x.Yen), g.Average(x => x.Yen), fit?.BaseCharge, fit?.CostPerKg, fit?.RSquare,
                tariff)];
    }

    /// <summary>A shipment's charge of a kind by the tariffs at its port: its own, else those of any port; null where none.</summary>
    private static double? Charge(FreightBook day, ActualShipment s, string kind)
    {
        FreightNode port = new(FreightNode.Port, s.Port!);
        foreach (FreightNode at in new[] { port, port.AnyOfKind() })
        {
            FreightNodeCharge[] found = [.. day.Charges.Where(c => c.Mode == s.Mode && c.Node == at && c.Kind == kind && c.Source != FreightSources.Derived)];
            if (found.Length == 0) continue;
            double sum = 0;
            foreach (FreightNodeCharge c in found)
            {
                double? one = c.Basis switch
                {
                    ChargeBases.ChargeableKg => Chargeable(s, c) * c.Amount,
                    ChargeBases.GoodsValue => s.GoodsYen * c.Amount / 100,
                    _ => c.Amount,
                };
                if (one is not double o) return null;
                sum += o;
            }
            return sum;
        }
        return null;
    }

    /// <summary>A shipment's chargeable weight as a charge counts it: the carrier's, else by the charge's kilograms a cubic metre.</summary>
    private static double? Chargeable(ActualShipment s, FreightNodeCharge c) =>
        s.ChargeableKg ?? (s.GrossKg is double g ? Math.Max(g, (s.Litres ?? 0) / 1000 * (c.KgPerM3 ?? ChargeBases.KgPerM3(s.Mode))) : null);

    private static List<LaneCalibration> Lanes(ActualShipment[] window, FreightBook day)
    {
        var freight = (
            from a in window
            where a.FreightYen > 0
            // As the freight invoices are fitted: sea freight beyond a share of the goods' value is taken for a wrong record.
            where a.Mode != FreightModes.Vessel || a.GoodsYen == null || a.FreightYen <= a.GoodsYen * FreightCharges.MaxSeaFreightShare
            let to = a.Mode == FreightModes.Vessel ? FreightNode.SharedPort : a.To
            select (a.Mode, a.From, To: to, Shipment: a, Yen: a.FreightYen!.Value)).ToList();
        Dictionary<(string, string, string), FreightFit> fits = Fit(freight.Select(x => (Key: $"{x.From.Kind}|{x.From.Code}", To: $"{x.To.Kind}|{x.To.Code}", x.Mode, Kg: x.Shipment.Charged, x.Yen)));
        return [..
            from x in freight
            group x by (x.Mode, x.From, x.To) into g
            where g.Count() >= Least
            let fit = fits.GetValueOrDefault(($"{g.Key.From.Kind}|{g.Key.From.Code}", $"{g.Key.To.Kind}|{g.Key.To.Code}", g.Key.Mode))
            orderby g.Key.Mode, g.Key.From.Kind, g.Key.From.Code, g.Key.To.Code
            select new LaneCalibration(g.Key.Mode, g.Key.From, g.Key.To, g.Count(), g.Sum(x => x.Yen), fit?.BaseCharge, fit?.CostPerKg, fit?.RSquare,
                day.Rate(g.Key.Mode, g.Key.From, g.Key.To) is FreightRate rate ? Priced(g.Select(x => x.Shipment), s => s.RevenueTons is double t ? rate.Base + rate.PerTon * t : null) : null)];
    }

    private static List<LegCalibration> Legs(ActualShipment[] window) => [..
        from a in window
        where a.Port != null && (a.Arrived != null || a.Delivered != null)
        group a by (a.Mode, a.From, Port: a.Port!) into g
        where g.Count() >= Least
        let toPort = g.Where(a => a.Arrived != null).Select(a => (double)(a.Arrived!.Value.DayNumber - a.Shipped.DayNumber)).ToList()
        let onward = g.Where(a => a.Arrived != null && a.Delivered != null).Select(a => (double)(a.Delivered!.Value.DayNumber - a.Arrived!.Value.DayNumber)).ToList()
        orderby g.Key.Mode, g.Key.From.Kind, g.Key.From.Code
        select new LegCalibration(g.Key.Mode, g.Key.From, g.Key.Port, g.Count(), Quantile(toPort, 0.5), Quantile(toPort, 0.9), Quantile(onward, 0.5), Quantile(onward, 0.9),
            Quantile(toPort, 0.6), Quantile(onward, 0.6))];

    /// <summary>The sum of what <paramref name="price"/> says of each; null where it cannot price one.</summary>
    private static double? Priced(IEnumerable<ActualShipment> shipments, Func<ActualShipment, double?> price) => ShipmentActuals.Sum(shipments.Select(price));

    /// <summary>The line through amount against chargeable weight of each key, as the freight invoices are fitted (<see cref="FreightCharges.Fit"/>).</summary>
    private static Dictionary<(string, string, string), FreightFit> Fit(IEnumerable<(string Key, string To, string Mode, double? Kg, double Yen)> points)
    {
        List<FreightShipment> rows = [.. points.Where(p => p.Kg > 0).Select(p => new FreightShipment(p.Key, p.To, p.Mode, p.Kg, p.Yen))];
        if (rows.Count == 0) return [];
        return FreightCharges.Fit(rows.AsPolarsQueryable()).ToList().ToDictionary(f => (f.SupplierGlobalCode, f.Warehouse, f.TransportMode));
    }

    /// <summary>The linear-interpolated quantile; null of none.</summary>
    private static double? Quantile(List<double> values, double q)
    {
        if (values.Count == 0) return null;
        values.Sort();
        double at = q * (values.Count - 1);
        int low = (int)Math.Floor(at);
        return low + 1 < values.Count ? values[low] + (at - low) * (values[low + 1] - values[low]) : values[low];
    }
}
