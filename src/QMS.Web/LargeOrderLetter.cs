using System.Globalization;
using QMS.Core.Decisions;

namespace QMS.Web;

/// <summary>The e-mail that asks for large replenishment orders: what, what for, and what they cost. The planner reads it over, edits it and sends it themselves.</summary>
public static class LargeOrderLetter
{
    public static string Subject(IReadOnlyList<LargeOrder> orders) => orders.Count == 1
        ? Text($"Approval to order {orders[0].Quantity} x {orders[0].Line.ITEMNUM} {orders[0].ITEMDESC}, {orders[0].Amount:#,0} yen of replenishment")
        : Text($"Approval for {orders.Count} orders, {orders.Sum(o => o.Amount):#,0} yen");

    public static string Body(IReadOnlyList<LargeOrder> orders, long above, string to, string from)
    {
        List<string> lines =
        [
            $"Dear {to},", "",
            Text($"May I have your approval for {(orders.Count == 1 ? "this order" : "these orders")}? {(orders.Count == 1 ? "It has" : "Each has")} more than {above:#,0} yen of replenishment: stock no customer waits for."), "",
        ];
        foreach (LargeOrder o in orders)
        {
            lines.Add(Text($"- {o.Line.ITEMNUM} {o.ITEMDESC}, warehouse {o.Line.Warehouse}: {o.Quantity} from vendor {o.Line.VendorCode} by {o.Line.TransportMode.ToLowerInvariant()}, {(o.Waited == 0 ? "" : Text($"{o.Waited} for customers who wait and {o.Quantity - o.Waited} to replenish, "))}{o.Amount:#,0} yen{(o.Waited == 0 ? "" : " for these")} at standard cost."));
            lines.Add(Text($"  Available {o.Available}, on order {o.OnOrder}; {o.Forecast:0.#} forecast over the {o.LeadDays} days it takes, safety stock {o.SafetyStock:0.#}.{(o.Note == null ? "" : " " + o.Note)}"));
        }
        if (orders.Count > 1) lines.AddRange(["", Text($"Together: {orders.Sum(o => o.Amount):#,0} yen. Please say which of them not to order.")]);
        lines.AddRange(["", "Best regards,", from]);
        return string.Join("\n", lines);
    }

    private static string Text(FormattableString text) => text.ToString(CultureInfo.InvariantCulture);
}
