using Microsoft.AspNetCore.Authentication;
using Polars.CSharp;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Route;
using QMS.Core.Runs;
using QMS.Core.Scenarios;
using QMS.Core.Storage;
using QMS.Web.Components;

namespace QMS.Web;

/// <summary>The planners' pages: Blazor on the server, which reads the lake and writes the planners' file itself.</summary>
public sealed class Web
{
    public static void Main(string[] args)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder(args);
        string Setting(string key) => Path.Combine(builder.Environment.ContentRootPath, builder.Configuration[key]
            ?? throw new InvalidOperationException($"{key} is not set (appsettings.json, {key.Replace(":", "__")} or --{key})."));
        AddDesk(builder.Services, Setting("Qms:Lake"), Setting("Qms:Overrides"),
            builder.Configuration["Qms:Settings"] is string file ? Path.Combine(builder.Environment.ContentRootPath, file) : null);
        SignIns.Add(builder.Services, Setting("Qms:Overrides"), builder.Configuration.GetValue("Qms:Trial", false));
        builder.Services.AddRazorComponents().AddInteractiveServerComponents();

        WebApplication app = builder.Build();
        SignIns.Use(app);
        app.UseAntiforgery();
        app.MapStaticAssets().AllowAnonymous();
        app.MapPost("/sign-out", async (HttpContext context, [Microsoft.AspNetCore.Mvc.FromForm] string? _) =>
        {
            await context.SignOutAsync();
            return Results.LocalRedirect(SignIns.Page);
        }).AllowAnonymous();
        // The tables to download, each in the format asked for.
        app.MapGet("/warehouse/moves/export", (string warehouse, double kg, string format, BinDesk desk) =>
            kg > 0 && desk.Warehouses().Contains(warehouse) ? Table($"moves-{warehouse}", format, () => desk.MoveRows(warehouse, kg)) : Results.NotFound());
        app.MapGet("/warehouse/bins/export", (string warehouse, string format, BinDesk desk) =>
            desk.Warehouses().Contains(warehouse) ? Table($"bins-{warehouse}", format, () => desk.SizeRows(warehouse)) : Results.NotFound());
        app.MapGet("/warehouse/places/export", (string warehouse, double kg, string format, BinDesk desk) =>
            kg > 0 && desk.Warehouses().Contains(warehouse) ? Table($"places-{warehouse}", format, () => desk.PlaceRows(warehouse, kg)) : Results.NotFound());
        app.MapGet("/requests/export", (string format, bool? settled, RequestDesk desk) => Table("erp-changes", format, () => ChangeRequests.Frame(desk.List(settled == true))));
        // An export as it was recorded: to download it again tells the buyers nothing new.
        app.MapGet("/purchasing/export", (long id, string format, PurchasingDesk desk) =>
            desk.Find(id) is var (export, lines) ? Table($"orders-{export.Day:yyyy-MM-dd}-{id}", format, () => PurchasingDesk.Frame(lines), dated: false) : Results.NotFound());
        app.MapRazorComponents<App>().AddInteractiveServerRenderMode();
        app.Run();
    }

    /// <summary>The rows as a file to download in the format asked for (<see cref="ExportFile.Formats"/>); 404 where there is no such format.</summary>
    private static IResult Table(string name, string format, Func<DataFrame> rows, bool dated = true)
    {
        if (ExportFile.Of(format) is not ExportFormat f) return Results.NotFound();
        using DataFrame table = rows();
        return Results.File(ExportFile.Bytes(table, f.Kind, name), f.ContentType, dated ? $"{name}-{DateTime.Today:yyyy-MM-dd}.{f.Kind}" : $"{name}.{f.Kind}");
    }

    /// <summary>What the pages work with: one desk for everyone, so that a decision shows on every open page.</summary>
    /// <param name="settings">The settings file a scenario's run takes (qms.toml); without it none runs or is published.</param>
    public static void AddDesk(IServiceCollection services, string lake, string overrides, string? settings = null)
    {
        services.AddSingleton(new PlanLake(lake));
        services.AddSingleton(_ => new DecisionStore(overrides));
        services.AddSingleton(_ => new CauseLabels(overrides));
        services.AddSingleton<Worklist>();
        services.AddSingleton(s => new BuyerOrders(s.GetRequiredService<Worklist>(), overrides));
        services.AddSingleton(_ => new LoadingAgreements(overrides));
        services.AddSingleton(_ => new QMS.Core.Freight.FreightTariffs(overrides));
        services.AddSingleton<QMS.Core.Freight.FreightDesk>();
        services.AddSingleton(_ => new QMS.Core.Shipments.ShipmentStore(overrides));
        services.AddSingleton<QMS.Core.Shipments.ShipmentDesk>();
        services.AddSingleton<QMS.Core.Shipments.CalibrationDesk>();
        services.AddSingleton<QMS.Core.Shipments.LoadingActualsDesk>();
        services.AddSingleton(_ => new InactiveItems(overrides));
        services.AddSingleton(_ => new BinCodes(overrides));
        services.AddSingleton(_ => new BinMeasures(overrides));
        services.AddSingleton<FlightApprovals>();
        services.AddSingleton(_ => new Approvers(overrides));
        services.AddSingleton(s => new OrderApprovals(s.GetRequiredService<Worklist>(), overrides));
        services.AddSingleton<ApproverDesk>();
        services.AddSingleton(_ => new PlanReleases(overrides));
        services.AddSingleton<OrdersDesk>();
        services.AddSingleton<ApprovalDesk>();
        services.AddSingleton<LoadingDesk>();
        services.AddSingleton<PlannerDesk>();
        services.AddSingleton<BinDesk>();
        services.AddSingleton(_ => new ScenarioStore(overrides));
        services.AddSingleton(_ => new ProductionOverrides(overrides));
        services.AddSingleton(_ => new ChangeRequests(overrides));
        services.AddSingleton(_ => new InputReasons(overrides));
        services.AddSingleton<RequestDesk>();
        services.AddSingleton<CauseDesk>();
        services.AddSingleton(_ => new RoutePriorities(overrides));
        services.AddSingleton<PriorityDesk>();
        services.AddSingleton(_ => new CustomerTypeRanks(overrides));
        services.AddSingleton<CustomerTypeDesk>();
        services.AddSingleton<BinMasterDesk>();
        services.AddSingleton<PurchasingDesk>();
        services.AddSingleton<ReasonDesk>();
        services.AddSingleton<InactiveDesk>();
        services.AddSingleton(new RunSettings(lake, overrides, settings));
        services.AddSingleton(new LakeJobs(lake, overrides));
        services.AddSingleton<RunDesk>();
        services.AddSingleton<ApprovalInbox>();
        services.AddSingleton(_ => new BacktestStore(overrides));
        services.AddSingleton<BacktestDesk>();
        services.AddSingleton<ParameterDesk>();
        services.AddSingleton<DataSummaryDesk>();
        services.AddSingleton<ItemDesk>();
        services.AddSingleton<InputDesk>();
        services.AddSingleton<SafetySuggestions>();
        services.AddSingleton<ScenarioDesk>();
        services.AddSingleton(_ => new AccountStore(overrides));
        services.AddSingleton<AccountDesk>();
    }
}
