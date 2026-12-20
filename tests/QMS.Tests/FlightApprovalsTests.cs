using Bunit;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Storage;
using QMS.Web;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

public sealed class FlightApprovalsTests : IDisposable
{
    private static readonly DateOnly Friday = new(2025, 7, 18), Today = DateOnly.FromDateTime(DateTime.Today);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-flights-{Guid.NewGuid():N}");
    private readonly BunitContext _page = new();
    private string Planners => Path.Combine(_root, "overrides.db");
    private PlanLake Lake => new(Path.Combine(_root, "lake"));
    private FlightApprovals Approvals => _page.Services.GetRequiredService<FlightApprovals>();
    private Approvers People => _page.Services.GetRequiredService<Approvers>();
    private BuyerOrders Buyers => _page.Services.GetRequiredService<BuyerOrders>();

    public FlightApprovalsTests()
    {
        Directory.CreateDirectory(_root);
        Someone.AtDesk(_page.Services, Path.Combine(_root, "lake"), Planners);
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        Publish();
    }

    public void Dispose()
    {
        _page.Dispose();
        PageWaits.DeleteFolder(_root);
    }

    /// <summary>The goods of 5 pieces cost 50,000 and fly for 20,000: 70,000 to approve.</summary>
    private void Publish(long quantity = 5, params BlockedFlight[] more)
    {
        SmartOrder order = new("other", "1", "v", "Vessel", "Sea", 9, 60, Friday.AddDays(60), null, "Y", null, null, "Steady Demand", "Active", 0, 0, 0, 0, 0, 1, "SEAL", "P", Friday);
        using DataFrame orders = DataFrame.From<SmartOrder>([order]);
        using DataFrame proposed = ProposedOrders.FromMrp(new[] { order }.AsPolarsQueryable(), Array.Empty<ConsolidatedItem>().AsPolarsQueryable()).ToDataFrame();
        BlockedFlight rod = new(
            "rod", "1", "v", "Air", "Bridge", quantity, 11, Friday.AddDays(11), Friday, "N", 20_000, "Single Demand", "Dormant", -5, 7, 0, 0, 1, "TAPERED ROD", "P", Friday, 3, 12, 10_000);
        using DataFrame flights = DataFrame.From<BlockedFlight>([rod, .. more]);
        using DataFrame pegs = DataFrame.From<Peg>(
        [
            new("rod", "1", Pegging.Order, "77|2", new(2025, 7, 21), Pegging.PoLine, "PO1|1", "v", new(2025, 10, 5), 4, 76), new("rod", "1", Pegging.Safety, "", Friday, "", "", "", null, 1, null),
        ]);
        Lake.Write(MrpTable.Name, orders, Friday);
        Lake.Write(ProposedOrders.Name, proposed, Friday);
        Lake.Write(Flights.Name, flights, Friday);
        Lake.Write(Pegging.Name, pegs, Friday);
    }

    private static readonly PlanLineKey Rod = new(Friday, "rod", "1", "v", "Air");

    private (FlightAnswer? Answer, DecisionRefusal? Refusal, string? Message) Record(string state, long quantity = 5, long approver = 1, DateOnly? on = null, string? note = "ok") =>
        Approvals.Record(new(Rod, state, quantity, approver, on ?? Today, note), null, "planner");

    private FlightRow Row() => Assert.Single(Approvals.Of(Friday)!);

    [Fact]
    public void An_approver_does_not_approve_the_flight_they_asked_for_themselves()
    {
        long other = People.Save("test", "b@example.com", "Bee", "Line Manager", 5_000_000).Id;
        Assert.Null(Approvals.Record(new(Rod, Approval.Asked, 5, other, Today, null), null, "lsc@example.com").Message);
        Assert.Contains("requested rod and cannot", Record(Approval.Approved).Message); // LSC's own answer
        Assert.Null(Record(Approval.Declined).Message);
        Assert.Contains("requested rod and cannot", Record(Approval.Approved).Message); // nor by way of a refusal
        Assert.Null(Record(Approval.Approved, approver: other).Message);
    }

    [Fact]
    public void There_is_one_approver_to_start_with_and_others_are_added_changed_and_retired()
    {
        Approver first = Assert.Single(People.All());
        Assert.Equal(("LSC", "lsc@example.com", "Sales Manager", (long)int.MaxValue), (first.Name, first.Email, first.Title, first.AmountLimit));

        People.Save("test", "b@example.com", "Bee", "Line Manager", 50_000);
        Assert.Equal(60_000, People.Save("test", "B@Example.com", "Bee", "Line Manager", 60_000).AmountLimit); // the same person
        Assert.Equal(["Bee", "LSC"], People.All().Select(a => a.Name));
        Assert.True(People.Retire("test", "b@example.com"));
        Assert.False(People.Retire("test", "b@example.com"));
        Assert.Equal(["LSC"], People.All().Select(a => a.Name));
        Assert.Throws<ArgumentException>(() => People.Retire("test", "nobody@example.com"));
        Assert.Throws<ArgumentException>(() => People.Save("test", "no address", "x", "y", 1));
        Assert.Throws<ArgumentException>(() => People.Save("test", "c@example.com", "x", "y", -1));
    }

    [Fact]
    public void Only_an_approval_orders_a_flight_and_the_buyers_are_told_whose()
    {
        // Not through an ordinary decision, whoever makes it.
        Worklist list = _page.Services.GetRequiredService<Worklist>();
        Assert.Equal(DecisionRefusal.NoSuchLine, list.Decide(new(Rod, 5, null, null), null, "planner").Refusal);
        Assert.Equal(DecisionRefusal.NoSuchLine, list.DecideAll(Friday, [new(Rod, 5, null, null)], null, "planner").Refusal);

        Assert.Null(Record(FlightApprovals.Asked, note: null).Refusal);
        Assert.Equal((FlightApprovals.Asked, (long?)null), (Row().State, Row().DecidedQty));
        Assert.Empty(Buyers.Open(Friday)!.Value.Lines);

        FlightAnswer approved = Record(FlightApprovals.Approved, quantity: 3, note: "Re: Approval to fly").Answer!;
        Assert.Equal(50_000, approved.Amount); // 3 pieces and the freight
        Assert.Equal((FlightApprovals.Approved, 3L), (Row().State, Row().DecidedQty!.Value));
        var (lines, held) = Buyers.Open(Friday)!.Value;
        BuyerLine line = Assert.Single(lines);
        Assert.Equal(("new", "rod", "Air", 3L, Worklist.Flight, $"LSC, Sales Manager, {Today:yyyy-MM-dd}"), (line.Action, line.ITEMNUM, line.TransportMode, line.Quantity, line.Source, line.ApprovedBy));
        Assert.Equal(1, held.Undecided); // the other line; a flight nobody approved is not the buyers' to wait for

        Assert.Contains("already approved", Record(FlightApprovals.Asked).Message);

        // Taken back after the buyers have it: they cancel.
        Buyers.Export(Friday, Path.Combine(_root, "1.csv"), (rows, path) => rows.WriteCsv(path), "planner");
        Record(FlightApprovals.Declined, note: "too long after all");
        Assert.Equal(FlightApprovals.Declined, Row().State);
        Assert.Equal((BuyerOrders.Cancel, 0L), (Buyers.Open(Friday)!.Value.Lines.Single().Action, Buyers.Open(Friday)!.Value.Lines.Single().Quantity));
    }

    [Fact]
    public void Nobody_approves_above_their_limit_nor_once_retired_nor_tomorrow()
    {
        Approver small = People.Save("test", "small@example.com", "Small", "Team Lead", 69_999);
        Assert.Contains("is authorized up to 69,999 yen. The request totals 70,000", Record(FlightApprovals.Approved, approver: small.Id).Message);
        Assert.Null(Record(FlightApprovals.Approved, quantity: 4, approver: small.Id).Refusal); // 60,000
        People.Retire("test", "small@example.com");
        Assert.Equal(DecisionRefusal.Invalid, Record(FlightApprovals.Approved, quantity: 4, approver: small.Id).Refusal);
        Assert.Equal("Small", Row().Answer!.ApproverName); // what they approved stays
        Assert.Equal(DecisionRefusal.Invalid, Record(FlightApprovals.Approved, on: Today.AddDays(1)).Refusal);
        Assert.Equal(DecisionRefusal.Invalid, Record(FlightApprovals.Approved, quantity: 0).Refusal);

        // The file holds the limit itself, and keeps what was answered.
        using SqliteConnection connection = new OverridesFile(Planners).Open();
        Assert.Contains("CHECK", Assert.Throws<SqliteException>(() => OverridesFile.Execute(connection,
            "INSERT INTO flight_answer SELECT NULL, plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode, snapshot_id, state, quantity, 70000, approver_id, approver_name, approver_email, approver_title, approver_limit, answered_on, note, decision_id, recorded_by, recorded_at, NULL, NULL FROM flight_answer")).Message);
        Assert.Contains("append-only", Assert.Throws<SqliteException>(() => OverridesFile.Execute(connection, "DELETE FROM flight_answer")).Message);
    }

    [Fact]
    public void A_plan_published_again_asks_again_and_a_flight_can_be_left_to_the_sea()
    {
        Record(FlightApprovals.Approved);
        Publish(quantity: 6);
        Assert.Equal((FlightApprovals.Open, true), (Row().State, Row().Earlier));
        Assert.Empty(Buyers.Open(Friday)!.Value.Lines);
        Assert.Null(Approvals.Drop(Rod, ReasonCodes.Budget, null, null, "planner").Refusal);
        Assert.Equal(FlightApprovals.Dropped, Row().State);
        Assert.Equal(DecisionRefusal.Invalid, Approvals.Drop(Rod, "no_such", null, null, "planner").Refusal);
        Assert.Null(Record(FlightApprovals.Asked).Refusal); // thought better of: asked after all
        Assert.Equal(FlightApprovals.Asked, Row().State);
    }

    [Fact]
    public void The_letter_does_not_promise_what_the_flight_does_not_bring_nor_a_cost_not_known()
    {
        static Peg Late(double quantity, DateOnly there) => new("rod", "1", Pegging.Allocated, "", Friday, Pegging.PoLine, "PO|1", "v", there, quantity, 10);
        BlockedFlight flight = new(
            "rod", "1", "v", "Air", "Bridge", 15, 98, new(2025, 10, 24), Friday, "N", null, "Single Demand", "Dormant", -5, 7, 0, 0, 1, "TAPERED ROD", "P", Friday, 0, 2.4, 5_000);
        Waiting some = Waiting.Of([Late(200, new(2025, 9, 20)), Late(15, new(2025, 12, 16))], flight.ArrivalDate, 15), none = Waiting.Of([Late(200, new(2025, 9, 20))], flight.ArrivalDate, 15);
        Assert.Equal((215, 15, 0), (some.Pieces, some.Helped, none.Helped));
        string letter = FlightLetter.Body(flight, 15, some, "LSC", "planner");
        Assert.Contains("The expected arrival by air is 2025-10-24, earlier for 15 of the backordered pieces.", letter);
        Assert.Contains("Amount: at least 75,000 yen, consisting of goods at standard cost of 75,000 yen and air freight of unknown amount (to be added).", letter);
        Assert.Contains("not earlier than supply already in transit", FlightLetter.Body(flight, 15, none, "LSC", "planner"));
    }

    [Fact]
    public void The_page_writes_the_letter_and_records_the_answer()
    {
        IRenderedComponent<PlanFlights> page = _page.Render<PlanFlights>();
        page.WaitForElement(".item").Click();
        string letter = page.WaitForElement("textarea").GetAttribute("value")!;
        Assert.Contains("Dear LSC,", letter);
        Assert.Contains("Without air freight, 4 pieces remain on backorder until 2025-10-05:\n- customer order 77-2: 4, required 2025-07-21, available 2025-10-05 (76 days late)\nThe expected arrival by air is 2025-07-29.", letter);
        Assert.Contains("12.0 kg per piece, 60 kg in total", letter);
        Assert.Contains("Amount: 70,000 yen, consisting of goods at standard cost of 50,000 yen and air freight of approx. 20,000 yen.", letter);
        Assert.StartsWith("mailto:lsc%40example.com?subject=Approval%20request%3A%20air%20freight%20for%205%20x%20rod", page.Find("a.button").GetAttribute("href"));
        Assert.Contains("reduce the sea order by 3 pieces", page.Markup);

        AngleSharp.Dom.IElement Button(string text) => page.FindAll("button").Single(b => b.TextContent.StartsWith(text));
        Button("Mark as requested").Click();
        page.WaitForAssertion(() => Assert.Contains("Requested from LSC", page.Find("tbody").TextContent));
        Assert.True(Button("Approve 5").HasAttribute("disabled")); // not without what they wrote
        page.Find("input[type=text]").Input("Re: yes, go ahead");
        Button("Approve 5").Click();
        page.WaitForAssertion(() => Assert.Contains("5 approved by LSC", page.Find("tbody").TextContent));
        Assert.Equal("Re: yes, go ahead", Row().Answer!.Note);
    }

    private static readonly BlockedFlight Tube = new(
        "tube", "2", "w", "Air", "Bridge", 2, 11, Friday.AddDays(11), Friday, "N", null, "Single Demand", "Dormant", -2, 0, 0, 0, 1, "LONG TUBE", "P", Friday, 0, 20, 30_000);

    [Fact]
    public void Several_flights_are_asked_for_and_answered_together_within_the_approvers_limit_on_all_of_them()
    {
        Publish(5, Tube); // 70,000 and 60,000
        PlanLineKey tube = new(Friday, "tube", "2", "w", "Air");
        Approver small = People.Save("test", "small@example.com", "Small", "Team Lead", 100_000);
        (IReadOnlyList<FlightAnswer> Answers, DecisionRefusal? Refusal, string? Message) All(string state, long approver, params AskedFlight[] flights) =>
            Approvals.RecordAll(new(Friday, flights, state, approver, Today, "Re: both"), null, "planner");

        // Each within the limit, not both: an amount is not split under it.
        var refused = All(FlightApprovals.Approved, small.Id, new(Rod, 5), new(tube, 2));
        Assert.Contains("is authorized up to 100,000 yen. The request totals 130,000", refused.Message);
        Assert.Equal(DecisionRefusal.Invalid, All(FlightApprovals.Approved, 1, new(Rod, 5), new(Rod, 5)).Refusal);
        Assert.Equal(DecisionRefusal.NoSuchLine, All(FlightApprovals.Approved, 1, new(Rod, 5), new(tube with { Warehouse = "9" }, 2)).Refusal);
        Assert.Equal(DecisionRefusal.Invalid, All(FlightApprovals.Approved, 1).Refusal);
        Assert.Empty(Approvals.Answers(Friday)); // all or none

        Assert.Equal(2, All(FlightApprovals.Approved, 1, new(Rod, 5), new(tube, 2)).Answers.Count);
        Assert.All(Approvals.Of(Friday)!, r => Assert.Equal(FlightApprovals.Approved, r.State));
        Assert.Equal(2, Buyers.Open(Friday)!.Value.Lines.Count);
        using SqliteConnection connection = new OverridesFile(Planners).Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "SELECT count(DISTINCT batch_id) || ' ' || min(batch_amount) || ' ' || max(batch_amount) FROM flight_answer";
        Assert.Equal("1 130000 130000", command.ExecuteScalar());
        Assert.Contains("CHECK", Assert.Throws<SqliteException>(() => OverridesFile.Execute(connection,
            "INSERT INTO flight_answer SELECT NULL, plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode, snapshot_id, state, quantity, amount, approver_id, approver_name, approver_email, approver_title, 100000, answered_on, note, decision_id, recorded_by, recorded_at, batch_id, batch_amount FROM flight_answer")).Message);
    }

    [Fact]
    public void The_page_asks_for_those_chosen_in_one_letter()
    {
        Publish(5, Tube);
        IRenderedComponent<PlanFlights> page = _page.Render<PlanFlights>();
        page.WaitForElement("[aria-label='Select all']").Change(true);
        string letter = page.WaitForElement("textarea").GetAttribute("value")!;
        Assert.Contains("From vendor v by air:\n- rod TAPERED ROD, warehouse 1: 5 pcs, 60 kg, 70,000 yen, arrival 2025-07-29 (earlier for 4 pieces, otherwise 2025-10-05)", letter);
        Assert.Contains("From vendor w by air:\n- tube LONG TUBE, warehouse 2: 2 pcs, 40 kg, at least 60,000 yen, arrival 2025-07-29 (not earlier than supply in transit)", letter);
        Assert.Contains("Total: 100 kg gross weight, at least 130,000 yen, goods at standard cost plus air freight where available.", letter);

        page.Find("[aria-label='Select tube 2']").Change(false); // only the rod: its own letter
        page.WaitForAssertion(() => Assert.Contains("rod (TAPERED ROD) is normally excluded from air freight", page.Find("textarea").GetAttribute("value")));
        page.Find("[aria-label='Select all']").Change(true);
        page.WaitForElement("input[type=text]").Input("Re: both, fine");
        page.FindAll("button").Single(b => b.TextContent.StartsWith("Approve all 2")).Click();
        page.WaitForAssertion(() => Assert.Equal(2, page.FindAll(".state.approved").Count));
        Assert.All(Approvals.Of(Friday)!, r => Assert.Equal("Re: both, fine", r.Answer!.Note));
    }
}
