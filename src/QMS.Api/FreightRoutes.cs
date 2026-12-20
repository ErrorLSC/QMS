using System.Security.Claims;
using QMS.Core.Accounts;
using QMS.Core.Freight;
using static QMS.Api.Answers;

namespace QMS.Api;

/// <summary>A lane's charge by quantity, as it is set: from a node to another, by a mode.</summary>
public sealed record RatePut(string? Mode, FreightNode? From, FreightNode? To, double? Base, double? PerTon);

/// <summary>A unit a lane charters, as it is set.</summary>
public sealed record UnitPut(string? Mode, FreightNode? From, FreightNode? To, string? Unit, double? Price, double? Kg, double? Litres, double? LengthM = null);

/// <summary>A tariff removed: its lane, and of a unit its name.</summary>
public sealed record TariffRemove(string? Mode, FreightNode? From, FreightNode? To, string? Unit = null);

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
                Rates = book.Rates.Select(r => new { r.Mode, r.From, r.To, r.Base, r.PerTon, r.SetBy, r.SetAt, UsedFor = FreightDesk.Used(r.Mode, r.From, r.To, unit: false) }),
                Units = book.Units.Select(u => new { u.Mode, u.From, u.To, u.Unit, u.Price, u.Kg, u.Litres, u.LengthM, u.SetBy, u.SetAt, UsedFor = FreightDesk.Used(u.Mode, u.From, u.To, unit: true) }),
            });
        });
        app.MapPost("/api/freight/rates", (RatePut put, FreightDesk desk, ClaimsPrincipal user) =>
            Missing(("mode", put.Mode), ("from", put.From), ("to", put.To), ("base", put.Base), ("perTon", put.PerTon))
            ?? Done(desk.Set(TokenSignIn.Of(user), new FreightRate(put.Mode!, put.From!, put.To!, put.Base!.Value, put.PerTon!.Value)))).Takes(Right.Freight);
        app.MapPost("/api/freight/units", (UnitPut put, FreightDesk desk, ClaimsPrincipal user) =>
            Missing(("mode", put.Mode), ("from", put.From), ("to", put.To), ("unit", put.Unit), ("price", put.Price), ("kg", put.Kg), ("litres", put.Litres))
            ?? Done(desk.Set(TokenSignIn.Of(user), new FreightUnit(put.Mode!, put.From!, put.To!, put.Unit!, put.Price!.Value, put.Kg!.Value, put.Litres!.Value, put.LengthM)))).Takes(Right.Freight);
        app.MapPost("/api/freight/rates/remove", (TariffRemove remove, FreightDesk desk, ClaimsPrincipal user) =>
            Missing(("mode", remove.Mode), ("from", remove.From), ("to", remove.To))
            ?? Done(desk.RemoveRate(TokenSignIn.Of(user), remove.Mode!, remove.From!, remove.To!))).Takes(Right.Freight);
        app.MapPost("/api/freight/units/remove", (TariffRemove remove, FreightDesk desk, ClaimsPrincipal user) =>
            Missing(("mode", remove.Mode), ("from", remove.From), ("to", remove.To), ("unit", remove.Unit))
            ?? Done(desk.RemoveUnit(TokenSignIn.Of(user), remove.Mode!, remove.From!, remove.To!, remove.Unit!))).Takes(Right.Freight);
    }

    private static IResult Done(string? refusal) => refusal == null ? Results.NoContent() : Wrong(refusal);
}
