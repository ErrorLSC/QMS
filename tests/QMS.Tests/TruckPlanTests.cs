using QMS.Core.Runs;
using QMS.Core.Fcl;
using QMS.Core.Network;

namespace QMS.Tests;

/// <summary>The trucks between warehouses: which go, for what, and what rides along.</summary>
public sealed class TruckPlanTests
{
    // Parcels from the parts warehouse and the yard to the branch.
    private static readonly ParcelRate Parts = new(1_500, 20_000), Yard = new(1_500, 20_000);

    private static TruckPlan Plan(params TruckCargo[] lines) => TruckPlans.Solve(lines, 8, [Parts, Yard], TruckType.Common, new Holding(MaxEarlyWeeks: 2), workers: 1, seed: 1);

    private static TruckCargo Rod(double kg, int due, double? length) => new(kg, kg / 1.4, 1_000, due, 1, true, length);

    private static string Trucks(TruckPlan plan) => string.Join("; ", plan.Weeks.Select(w => $"{w.Week}: {string.Join(" + ", w.Trucks.Select(t => t.Name))}"));

    [Theory]
    [InlineData(3.0, "0: 2 t")]
    [InlineData(3.7, "0: 4 t")]
    [InlineData(6.2, "0: 4 t")]
    [InlineData(6.4, "0: 10 t")]
    [InlineData(12.0, "0: 10 t")] // longer than any bed: counted to the longest
    [InlineData(null, "0: 10 t")]
    public void One_rod_takes_the_smallest_truck_it_fits(double? length, string trucks) => Assert.Equal(trucks, Trucks(Plan(Rod(20, 0, length))));

    [Fact]
    public void A_rod_of_unknown_weight_still_needs_a_truck() => Assert.Equal("0: 4 t", Trucks(Plan(Rod(0, 0, 4.3))));

    [Fact]
    public void A_line_settled_for_a_week_goes_in_it()
    {
        // The same as below, but the rod agreed for week 3: it goes then, the filters due by then ride along with it.
        TruckCargo Filter(int due) => new(30, 120, 5_000, due);
        TruckPlan plan = Plan(Rod(200, 3, 3.7) with { EarliestWeek = 3 }, Filter(2), Filter(4), Filter(5), Filter(1));
        Assert.Equal(3, plan.Lines[0].Week);
        Assert.Equal("1: ; 3: 4 t", Trucks(plan));
        Assert.Equal([(3, true), (1, false), (3, true), (3, true), (1, false)], plan.Lines);
    }

    [Fact]
    public void Other_goods_ride_along_for_nothing_and_early_but_never_late()
    {
        TruckCargo Filter(int due) => new(30, 120, 5_000, due);
        TruckPlan plan = Plan(Rod(200, 2, 3.7), Filter(2), Filter(4), Filter(5), Filter(1));

        // In week 1, for the filter due then and that due in week 2; those of weeks 4 and 5 may not leave so early, and share
        // a parcel. In week 2 the truck would take the one of week 4, and leave two parcels.
        Assert.True(plan.Optimal);
        Assert.Equal([(1, true), (1, true), (4, false), (4, false), (1, true)], plan.Lines);
        Assert.Equal("1: 4 t; 4: ", Trucks(plan));
        Assert.Equal(50_000 + 1_500 + 20_000 * 0.24, plan.Freight, 6);
    }

    [Fact]
    public void Without_long_goods_parcels_go_until_a_truck_is_cheaper()
    {
        TruckPlan few = Plan(new TruckCargo(50, 200, 100, 0)), many = Plan(new TruckCargo(500, 3_000, 100, 0));
        Assert.Equal(("0: ", 1_500 + 4_000.0, false), (Trucks(few), few.Freight, few.Lines[0].OnTruck));
        Assert.Equal(("0: 2 t", 35_000.0, true), (Trucks(many), many.Freight, many.Lines[0].OnTruck));
    }

    [Fact]
    public void Long_goods_do_not_count_on_the_room_of_shorter_trucks()
    {
        // 12 t of 6.4 m: two of 10 t, though 10 t and 2 t would carry the weight. With 1.5 t of it 3 m long, a 2 t truck takes those.
        Assert.Equal("0: 10 t + 10 t", Trucks(Plan(Rod(6_000, 0, 6.4), Rod(6_000, 0, 6.4))));
        Assert.Equal("0: 2 t + 10 t", Trucks(Plan(Rod(5_000, 0, 6.4), Rod(5_000, 0, 6.4), Rod(1_500, 0, 3.0))));
    }

    [Theory]
    [InlineData("DRIFTER ROD T38 3.7M", 3.7)]
    [InlineData("ROD 3.66 M HEX", 3.66)]
    [InlineData("ROD T45 3660MM", 3.66)]
    [InlineData("ROD T45-3050", 3.05)]
    [InlineData("ROD 12 FT", 3.6576)]
    [InlineData("ROD M16", null)]
    [InlineData("ROD 51MM", null)]
    [InlineData(null, null)]
    public void A_length_is_read_from_the_description(string? text, double? metres) => Assert.Equal(metres, Cargo.LengthOf(text) is double m ? Math.Round(m, 4) : null);

    [Fact]
    public void Prices_are_no_settings()
    {
        static string Refused(string text) => Assert.Throws<InvalidDataException>(() => QmsConfig.Parse(text)).Message;
        Assert.Contains("Truck units from any warehouse", Refused("[[network.trucks]]\nname = \"van\"\nkg = 350\nlitres = 2000\nlength_m = 1.8\nprice = 9000\n"));
        Assert.Contains("Vessel unit from any vendor to the port", Refused("[consolidation]\ncontainer_price = 167048\n"));
    }
}
