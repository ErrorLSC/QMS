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
    /// Makes the means a shipment of each kind at a port, by a mode, its tariffs: the mean a shipment is entered for good
    /// (in the place of the one entered so), then each kind's other charges there valid on the calibration's day are ended.
    /// </summary>
    public string? AdoptPort(Person by, string mode, string port)
    {
        if (by.Lacks(Right.Freight) is string no) return no;
        if (Of() is not CalibrationResult result || result.Ports.Where(p => p.Mode == mode && p.Port == port).ToList() is not { Count: > 0 } found)
            return $"No {mode} charges at port {port} were calibrated.";
        FreightNode node = new(FreightNode.Port, port);
        List<FreightNodeCharge> others = [.. tariffs.Now().Charges.Where(c => c.Mode == mode && c.Node == node && found.Any(f => f.Kind == c.Kind) && c.HoldsOn(result.To)
            && !(c.Basis == ChargeBases.Shipment && c.ValidFrom == null))];
        if (freight.SetAll(by, [], found.Select(f => new FreightNodeCharge(mode, node, f.Kind, ChargeBases.Shipment, Math.Round(f.MeanYen)))) is string refused) return refused;
        foreach (FreightNodeCharge old in others)
            if (freight.RemoveCharge(by, old.Mode, old.Node, old.Kind, old.Basis, old.ValidFrom) is string notEnded) return notEnded;
        return null;
    }

    /// <summary>Makes a lane's fit its charge by quantity: the base a shipment, and a revenue ton at a tonne of chargeable weight.</summary>
    public string? AdoptLane(Person by, string mode, FreightNode from, FreightNode to)
    {
        if (by.Lacks(Right.Freight) is string no) return no;
        if (Of()?.Lanes.FirstOrDefault(l => l.Mode == mode && l.From == from && l.To == to) is not LaneCalibration lane)
            return $"No {mode} lane from {from} to {to} was calibrated.";
        if (lane.FitBase is not double fitBase || lane.FitPerKg is not double perKg) return $"The {mode} lane from {from} to {to} has too few shipments of different weights to fit.";
        if (!lane.Adoptable) return $"The fit explains too little of the {mode} lane's freight from {from} to {to} (R² {lane.RSquare:0.00}, at least {Calibration.AdoptRSquare:0.0} is required).";
        return freight.SetAll(by, [new FreightRate(mode, from, to, Math.Round(fitBase), Math.Round(perKg * 1000))], []);
    }
}
