using QMS.Core.Decisions;
using QMS.Core.Fcl;
using QMS.Core.Freight;
using QMS.Core.Shipments;

namespace QMS.Tests;

/// <summary>The loadings settled with the vendors against the sea shipments that took their lines.</summary>
public sealed class LoadingActualsTests
{
    private static readonly DateOnly Week = new(2025, 6, 2), PlanDay = new(2025, 5, 30), EarlierPlan = new(2025, 5, 23); // a Monday, and two Fridays before

    private static LoadingEvent Said(string po, string line, string state, DateOnly? week, DateOnly at) => new(po, line, state, week, "planner@example.org", at.ToDateTime(TimeOnly.MinValue));

    private static Shipment Sea(string no, DateOnly shipped, params (string Po, string Line, double Qty)[] lines) =>
        new(no, FreightModes.Vessel, new(FreightNode.Vendor, "V"), new(FreightNode.Warehouse, "1"), "port", shipped, null, null, null, 1_000, null, ShipmentSources.Edi,
            [new("i-" + no, shipped, "JPY", null, 50_000)], [.. lines.Select(l => new ShipmentLine("i-" + no, l.Po, l.Line, "item", l.Qty))]);

    private static OpenCargoLine Planned(string po, string line, DateOnly day, double kg) =>
        new(po, line, "item", "1", "V", 10, kg, 1_000, day.AddDays(-30), day, null, "Load", 1, Week, 4, 4_000, 120_000, day, WeekContainerMix: "1 x 40HQ, 3 x 20GP");

    [Fact]
    public void Lines_agreed_for_a_week_are_held_against_the_shipments_that_took_them()
    {
        LoadingEvent[] history =
        [
            Said("P1", "1", LoadingEvent.Agreed, Week, new(2025, 5, 20)),
            Said("P1", "2", LoadingEvent.Agreed, Week, new(2025, 5, 20)),
            Said("P2", "1", LoadingEvent.Agreed, Week, new(2025, 5, 20)),
            Said("P3", "1", LoadingEvent.Agreed, Week, new(2025, 5, 20)),
            Said("P3", "1", LoadingEvent.Released, null, new(2025, 5, 25)), // left to the plan again before it went
            Said("P4", "1", LoadingEvent.Agreed, Week.AddDays(14), new(2025, 6, 10)), // its week not over yet
        ];
        Shipment[] shipments =
        [
            Sea("A", Week.AddDays(3), ("P1", "1-1", 4), ("P1", "2", 5), ("P9", "1", 1)), // in the week; P9 never settled
            Sea("B", Week.AddDays(9), ("P1", "1-2", 6)), // the rest of a split line, late
            Sea("C", Week.AddDays(2), ("P3", "1", 2)),
        ];
        List<ActualShipment> actuals = ShipmentActuals.Of(shipments, KeptShipments.None, SpotRates.None);
        OpenCargoLine[] plans = [Planned("P1", "1", EarlierPlan, 999), Planned("P1", "1", PlanDay, 100), Planned("P1", "2", PlanDay, 50), Planned("P2", "1", PlanDay, 30)];

        actuals = [.. actuals.Select(a => a.ShipmentNo == "A" ? a with { ContainerTypes = ["20GP", "20GP"] } : a)];
        LoadingComparison c = LoadingActuals.Of(history, shipments, actuals, plans, new Dictionary<string, string>(), Week.AddDays(10));

        SailingActual s = c.Sailings.Single(x => x.Week == Week);
        // P1-1 and P1-2 shipped in the week (P1-1 split, its first part counts); P2-1 not shipped; P3 released.
        Assert.Equal((3, 2, 0, 0, 1, 0), (s.Lines, s.ShippedInWeek, s.ShippedLate, s.ShippedEarly, s.NotShipped, s.Pending));
        Assert.Equal((PlanDay, 180.0, 4L, 4_000.0, 120_000.0), (s.PlanDay!.Value, s.PlannedLinesKg!.Value, s.PlannedContainers!.Value, s.PlannedSailingKg!.Value, s.PlannedFreight!.Value));
        Assert.Equal(["A", "B"], s.Shipments);
        Assert.Equal(("1 x 40HQ, 3 x 20GP", 2, "2 x 20GP"), (s.PlannedMix!, s.ActualContainers!.Value, s.ActualMix!)); // B went LCL
        Assert.Equal((2_000.0, 100_000.0), (s.ActualKg!.Value, s.ActualFreightYen!.Value));
        Assert.Equal(1, c.Sailings.Single(x => x.Week == Week.AddDays(14)).Pending);

        Assert.Equal([(string?)"A", "B"], c.Lines.Where(l => l.PONUM == "P1" && l.POLINE == "1").Select(l => l.ShipmentNo));
        Assert.Equal([0, 3], c.Lines.Where(l => l.PONUM == "P1" && l.POLINE == "1").Select(l => l.DaysLate!.Value));
        Assert.Equal(("V", (int?)null), c.Lines.Where(l => l.PONUM == "P2").Select(l => (l.VendorCode, l.DaysLate)).Single());

        // What went that no loading settled: P9 on A, and P3 on C (released before it went).
        Assert.Equal([("A", 3, 1), ("C", 1, 1)], c.Unplanned.Select(u => (u.ShipmentNo, u.Lines, u.Unplanned)));
    }

    [Fact]
    public void A_week_agreed_after_the_line_went_does_not_plan_it()
    {
        LoadingEvent[] history = [Said("P1", "1", LoadingEvent.Agreed, Week, Week.AddDays(5))];
        Shipment[] shipments = [Sea("A", Week.AddDays(3), ("P1", "1", 4))];
        LoadingComparison c = LoadingActuals.Of(history, shipments, ShipmentActuals.Of(shipments, KeptShipments.None, SpotRates.None), [], new Dictionary<string, string>(), Week.AddDays(10));
        Assert.Empty(c.Sailings);
        Assert.Equal("A", Assert.Single(c.Unplanned).ShipmentNo);
    }
}
