using QMS.Core.Decisions;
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
        builder.Services.AddRazorComponents().AddInteractiveServerComponents();

        WebApplication app = builder.Build();
        app.UseAntiforgery();
        app.MapStaticAssets();
        // With a byte order mark, by which Excel knows the text is UTF-8.
        static IResult Csv(string name, string text) => Results.File([.. System.Text.Encoding.UTF8.GetPreamble(), .. System.Text.Encoding.UTF8.GetBytes(text)], "text/csv", name);
        app.MapGet("/warehouse/moves.csv", (string warehouse, double kg, PlannerDesk desk) =>
            kg > 0 && desk.BinWarehouses().Contains(warehouse) ? Csv($"moves-{warehouse}.csv", desk.MovesCsv(warehouse, kg)) : Results.NotFound());
        app.MapGet("/warehouse/bins.csv", (string warehouse, PlannerDesk desk) =>
            desk.BinWarehouses().Contains(warehouse) ? Csv($"bins-{warehouse}.csv", desk.BinsCsv(warehouse)) : Results.NotFound());
        app.MapGet("/warehouse/places.csv", (string warehouse, double kg, PlannerDesk desk) =>
            kg > 0 && desk.BinWarehouses().Contains(warehouse) ? Csv($"places-{warehouse}.csv", desk.PlacesCsv(warehouse, kg)) : Results.NotFound());
        app.MapRazorComponents<App>().AddInteractiveServerRenderMode();
        app.Run();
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
        services.AddSingleton(_ => new InactiveItems(overrides));
        services.AddSingleton(_ => new BinCodes(overrides));
        services.AddSingleton(_ => new BinMeasures(overrides));
        services.AddSingleton<FlightApprovals>();
        services.AddSingleton(_ => new Approvers(overrides));
        services.AddSingleton(s => new OrderApprovals(s.GetRequiredService<Worklist>(), overrides));
        services.AddSingleton(_ => new PlanReleases(overrides));
        services.AddSingleton<PlannerDesk>();
        services.AddSingleton(_ => new ScenarioStore(overrides));
        services.AddSingleton(_ => new ProductionOverrides(overrides));
        services.AddSingleton(_ => new InputReasons(overrides));
        services.AddSingleton(new RunSettings(lake, overrides, settings));
        services.AddSingleton<ScenarioDesk>();
    }
}
