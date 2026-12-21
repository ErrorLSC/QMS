using QMS.Core.Accounts;
using QMS.Core.Freight;

namespace QMS.Core.Shipments;

/// <summary>
/// The tariffs against the actual shipments, for everyone to read; a manager adopts what the shipments say as the
/// tariffs (<see cref="Right.Freight"/>), entered in their name.
/// </summary>
public sealed class CalibrationDesk(ShipmentDesk shipments, FreightTariffs tariffs, FreightDesk freight)
{
    /// <summary>The year of shipments to the latest one shipped, against the tariffs of that day; null where there are none.</summary>
    public CalibrationResult? Of()
    {
        List<ActualShipment> actuals = shipments.Actuals();
        if (actuals.Count == 0) return null;
        return Calibration.Of(actuals, tariffs.Now(), actuals.Max(a => a.Shipped));
    }

    /// <summary>
    /// Makes the means a shipment of each kind at a port, by a mode, its tariffs: each kind's charges there valid on the
    /// calibration's day are ended, and the mean a shipment entered for good.
    /// </summary>
    public string? AdoptPort(Person by, string mode, string port)
    {
        if (by.Lacks(Right.Freight) is string no) return no;
        if (Of() is not CalibrationResult result || result.Ports.Where(p => p.Mode == mode && p.Port == port).ToList() is not { Count: > 0 } found)
            return $"No {mode} charges at port {port} were calibrated.";
        FreightNode node = new(FreightNode.Port, port);
        foreach (FreightNodeCharge old in tariffs.Now().Charges.Where(c => c.Mode == mode && c.Node == node && found.Any(f => f.Kind == c.Kind) && c.HoldsOn(result.To)))
            if (freight.RemoveCharge(by, old.Mode, old.Node, old.Kind, old.Basis, old.ValidFrom) is string refused) return refused;
        return freight.SetAll(by, [], found.Select(f => new FreightNodeCharge(mode, node, f.Kind, ChargeBases.Shipment, Math.Round(f.MeanYen))));
    }

    /// <summary>Makes a lane's fit its charge by quantity: the base a shipment, and a revenue ton at a tonne of chargeable weight.</summary>
    public string? AdoptLane(Person by, string mode, FreightNode from, FreightNode to)
    {
        if (by.Lacks(Right.Freight) is string no) return no;
        if (Of()?.Lanes.FirstOrDefault(l => l.Mode == mode && l.From == from && l.To == to) is not LaneCalibration lane)
            return $"No {mode} lane from {from} to {to} was calibrated.";
        if (lane.FitBase is not double fitBase || lane.FitPerKg is not double perKg) return $"The {mode} lane from {from} to {to} has too few shipments of different weights to fit.";
        return freight.SetAll(by, [new FreightRate(mode, from, to, Math.Round(fitBase), Math.Round(perKg * 1000))], []);
    }
}
