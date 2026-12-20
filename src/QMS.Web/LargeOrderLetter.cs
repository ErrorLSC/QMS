using QMS.Core.Decisions;
using static System.FormattableString;

namespace QMS.Web;

/// <summary>The e-mail that asks for large replenishment orders: what, what for, and what they cost. The planner reads it over, edits it and sends it themselves.</summary>
public static class LargeOrderLetter
{
    public static string Subject(IReadOnlyList<LargeOrder> orders) => orders.Count == 1
        ? Invariant($"Approval request: order of {orders[0].Quantity} x {orders[0].Line.ITEMNUM} {orders[0].ITEMDESC}, {orders[0].Amount:#,0} yen of replenishment")
        : Invariant($"Approval request: {orders.Count} orders, {orders.Sum(o => o.Amount):#,0} yen");

    public static string Body(IReadOnlyList<LargeOrder> orders, long above, string to, string from)
    {
        List<string> lines =
        [
            $"Dear {to},", "",
            Invariant($"I would like to request your approval for the following {(orders.Count == 1 ? "order. Its" : "orders. Their")} replenishment value{(orders.Count == 1 ? " exceeds" : "s each exceed")} {above:#,0} yen, excluding quantities for backorders."), "",
        ];
        foreach (LargeOrder o in orders)
        {
            lines.Add(Invariant($"- {o.Line.ITEMNUM} {o.ITEMDESC}, warehouse {o.Line.Warehouse}: {o.Quantity} from vendor {o.Line.VendorCode} by {o.Line.TransportMode.ToLowerInvariant()}, {(o.Waited == 0 ? "" : Invariant($"{o.Waited} for backorders and {o.Quantity - o.Waited} for replenishment, "))}{o.Amount:#,0} yen{(o.Waited == 0 ? "" : " for these")} at standard cost."));
            lines.Add(Invariant($"  Available {o.Available}, on order {o.OnOrder}; {o.Forecast:0.#} forecast demand over the lead time of {o.LeadDays} days, safety stock {o.SafetyStock:0.#}.{(o.Note == null ? "" : " " + o.Note)}"));
        }
        if (orders.Count > 1) lines.AddRange(["", Invariant($"Total: {orders.Sum(o => o.Amount):#,0} yen. Please indicate any orders that should not be placed.")]);
        lines.AddRange(["", "Best regards,", from]);
        return string.Join("\n", lines);
    }
}
