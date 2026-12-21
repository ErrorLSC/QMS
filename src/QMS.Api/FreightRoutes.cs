using System.Security.Claims;
using QMS.Core.Accounts;
using QMS.Core.Freight;
using static QMS.Api.Answers;

namespace QMS.Api;

/// <summary>A lane's charge by quantity, as it is set: from a node to another, by a mode.</summary>
public sealed record RatePut(string? Mode, FreightNode? From, FreightNode? To, double? Base, double? PerTon, DateOnly? ValidFrom = null, DateOnly? ValidTo = null);

/// <summary>A unit a lane charters, as it is set.</summary>
public sealed record UnitPut(string? Mode, FreightNode? From, FreightNode? To, string? Unit, double? Price, double? Kg, double? Litres, double? LengthM = null, DateOnly? ValidFrom = null, DateOnly? ValidTo = null);

/// <summary>A charge at a node, as it is set: by a mode, its kind, basis and amount (yen, yen a chargeable kg, or a per cent).</summary>
public sealed record ChargePutAt(string? Mode, FreightNode? Node, string? Kind, string? Basis, double? Amount, double? KgPerM3 = null, DateOnly? ValidFrom = null, DateOnly? ValidTo = null);

/// <summary>A lane's transit days, as they are set.</summary>
public sealed record TransitPut(string? Mode, FreightNode? From, FreightNode? To, double? Days, DateOnly? ValidFrom = null, DateOnly? ValidTo = null);

/// <summary>A charge at a node removed, by its mode, node, kind, basis and the day it holds from.</summary>
public sealed record ChargeRemoveAt(string? Mode, FreightNode? Node, string? Kind, string? Basis, DateOnly? ValidFrom = null);

/// <summary>A tariff removed: its lane, of a unit its name, and the day it holds from (none: one valid since always).</summary>
public sealed record TariffRemove(string? Mode, FreightNode? From, FreightNode? To, string? Unit = null, DateOnly? ValidFrom = null);

/// <summary>
/// The freight tariffs: read by every account, each with what planning takes it for (null: not yet); kept by a manager
/// (403 else; 400 where a rule is broken).
/// </summary>
internal static class FreightRoutes
{
    public static void Map(WebApplication app)
    {
        app.MapGet("/api/freight", (FreightDesk desk) =>
        {
            FreightBook book = desk.Book();
            return Results.Ok(new
            {
                Rates = book.Rates.Select(r => new { r.Mode, r.From, r.To, r.Base, r.PerTon, r.ValidFrom, r.ValidTo, r.Source, r.SetBy, r.SetAt, UsedFor = FreightDesk.Used(r.Mode, r.From, r.To, unit: false) }),
                Units = book.Units.Select(u => new { u.Mode, u.From, u.To, u.Unit, u.Price, u.Kg, u.Litres, u.LengthM, u.ValidFrom, u.ValidTo, u.Source, u.SetBy, u.SetAt, UsedFor = FreightDesk.Used(u.Mode, u.From, u.To, unit: true) }),
                Transits = book.Transits.Select(t => new { t.Mode, t.From, t.To, t.Days, t.ValidFrom, t.ValidTo, t.Source, t.SetBy, t.SetAt, UsedFor = FreightDesk.Used(t) }),
                Charges = book.Charges.Select(c => new { c.Mode, c.Node, c.Kind, c.Basis, c.Amount, c.KgPerM3, c.ValidFrom, c.ValidTo, c.Source, c.SetBy, c.SetAt, UsedFor = FreightDesk.Used(c) }),
            });
        });
        app.MapPost("/api/freight/rates", (RatePut put, FreightDesk desk, ClaimsPrincipal user) =>
            Missing(("mode", put.Mode), ("from", put.From), ("to", put.To), ("base", put.Base), ("perTon", put.PerTon))
            ?? Done(desk.Set(TokenSignIn.Of(user), new FreightRate(put.Mode!, put.From!, put.To!, put.Base!.Value, put.PerTon!.Value, ValidFrom: put.ValidFrom, ValidTo: put.ValidTo)))).Takes(Right.Freight);
        app.MapPost("/api/freight/units", (UnitPut put, FreightDesk desk, ClaimsPrincipal user) =>
            Missing(("mode", put.Mode), ("from", put.From), ("to", put.To), ("unit", put.Unit), ("price", put.Price), ("kg", put.Kg), ("litres", put.Litres))
            ?? Done(desk.Set(TokenSignIn.Of(user), new FreightUnit(put.Mode!, put.From!, put.To!, put.Unit!, put.Price!.Value, put.Kg!.Value, put.Litres!.Value, put.LengthM, ValidFrom: put.ValidFrom, ValidTo: put.ValidTo)))).Takes(Right.Freight);
        app.MapPost("/api/freight/rates/remove", (TariffRemove remove, FreightDesk desk, ClaimsPrincipal user) =>
            Missing(("mode", remove.Mode), ("from", remove.From), ("to", remove.To))
            ?? Done(desk.RemoveRate(TokenSignIn.Of(user), remove.Mode!, remove.From!, remove.To!, remove.ValidFrom))).Takes(Right.Freight);
        app.MapPost("/api/freight/units/remove", (TariffRemove remove, FreightDesk desk, ClaimsPrincipal user) =>
            Missing(("mode", remove.Mode), ("from", remove.From), ("to", remove.To), ("unit", remove.Unit))
            ?? Done(desk.RemoveUnit(TokenSignIn.Of(user), remove.Mode!, remove.From!, remove.To!, remove.Unit!, remove.ValidFrom))).Takes(Right.Freight);
        app.MapPost("/api/freight/transits", (TransitPut put, FreightDesk desk, ClaimsPrincipal user) =>
            Missing(("mode", put.Mode), ("from", put.From), ("to", put.To), ("days", put.Days))
            ?? Done(desk.Set(TokenSignIn.Of(user), new FreightTransit(put.Mode!, put.From!, put.To!, put.Days!.Value, ValidFrom: put.ValidFrom, ValidTo: put.ValidTo)))).Takes(Right.Freight);
        app.MapPost("/api/freight/transits/remove", (TariffRemove remove, FreightDesk desk, ClaimsPrincipal user) =>
            Missing(("mode", remove.Mode), ("from", remove.From), ("to", remove.To))
            ?? Done(desk.RemoveTransit(TokenSignIn.Of(user), remove.Mode!, remove.From!, remove.To!, remove.ValidFrom))).Takes(Right.Freight);
        app.MapPost("/api/freight/charges", (ChargePutAt put, FreightDesk desk, ClaimsPrincipal user) =>
            Missing(("mode", put.Mode), ("node", put.Node), ("kind", put.Kind), ("basis", put.Basis), ("amount", put.Amount))
            ?? Done(desk.Set(TokenSignIn.Of(user), new FreightNodeCharge(put.Mode!, put.Node!, put.Kind!, put.Basis!, put.Amount!.Value, put.KgPerM3, ValidFrom: put.ValidFrom, ValidTo: put.ValidTo)))).Takes(Right.Freight);
        app.MapPost("/api/freight/charges/remove", (ChargeRemoveAt remove, FreightDesk desk, ClaimsPrincipal user) =>
            Missing(("mode", remove.Mode), ("node", remove.Node), ("kind", remove.Kind), ("basis", remove.Basis))
            ?? Done(desk.RemoveCharge(TokenSignIn.Of(user), remove.Mode!, remove.Node!, remove.Kind!, remove.Basis!, remove.ValidFrom))).Takes(Right.Freight);
        // A file another system made is the body (text/csv): POST /api/freight/import[?name=tariffs.csv]. All its rows are set, or none.
        app.MapPost("/api/freight/import", async (string? name, HttpRequest request, FreightDesk desk, ClaimsPrincipal user) =>
        {
            if (request.ContentLength > FreightFile.Most) return Results.Problem($"The file is too large. The maximum size is {FreightFile.Most / 1024 / 1024} MB.", statusCode: 413);
            using MemoryStream file = new();
            await request.Body.CopyToAsync(file, request.HttpContext.RequestAborted);
            var (rates, units, charges, transits, refusal) = desk.ImportEvery(TokenSignIn.Of(user), file.ToArray(), Blank(name) ?? "The file");
            return refusal == null ? Results.Ok(new { Rates = rates, Units = units, Charges = charges, Transits = transits }) : Wrong(refusal);
        }).Takes(Right.Freight);
        // What each lane of a published plan was charged by: GET /api/freight/lanes?day=yyyy-MM-dd (the newest plan without one).
        app.MapGet("/api/freight/lanes", (DateOnly? day, QMS.Core.Storage.PlanLake lake) =>
            (day ?? (lake.PublishedDays(QMS.Core.Demand.MrpTable.Name) is [DateOnly newest, ..] ? newest : null)) is not DateOnly at ? None("No plan has been published.")
            : FreightUse.Of(lake, at) is List<LaneCharge> charges ? Results.Ok(charges) : None($"The plan of {at:yyyy-MM-dd} kept no record of its freight tariffs."));
    }

    private static IResult Done(string? refusal) => refusal == null ? Results.NoContent() : Wrong(refusal);
}
