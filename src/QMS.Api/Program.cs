using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.ResponseCompression;
using QMS.Api;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Route;
using QMS.Core.Runs;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

// The lake the plans are read from (`qms` writes it: [lake] path in qms.toml), relative to the content root.
string lake = builder.Configuration["Qms:Lake"]
    ?? throw new InvalidOperationException("Qms:Lake is not set: the path of the plans' lake (appsettings.json, QMS__Lake or --Qms:Lake).");
builder.Services.AddSingleton(new PlanLake(Path.Combine(builder.Environment.ContentRootPath, lake)));
// The planners' decisions (a SQLite file, made on first use), relative to the content root.
string Overrides() => Path.Combine(builder.Environment.ContentRootPath, builder.Configuration["Qms:Overrides"]
    ?? throw new InvalidOperationException("Qms:Overrides is not set: the path of the planners' decisions (appsettings.json, QMS__Overrides or --Qms:Overrides)."));
builder.Services.AddSingleton(services => new DecisionStore(Overrides()));
// Their what-if scenarios, in the same file.
builder.Services.AddSingleton(services => new ScenarioStore(Overrides()));
builder.Services.AddSingleton(services => new CauseLabels(Overrides()));
builder.Services.AddSingleton<Worklist>();
builder.Services.AddSingleton(services => new Approvers(Overrides()));
builder.Services.AddSingleton(services => new OrderApprovals(services.GetRequiredService<Worklist>(), Overrides()));
builder.Services.AddSingleton<ApproverDesk>();
builder.Services.AddSingleton(services => new InputReasons(Overrides()));
builder.Services.AddSingleton(services => new InactiveItems(Overrides()));
builder.Services.AddSingleton<ReasonDesk>();
builder.Services.AddSingleton<InactiveDesk>();
builder.Services.AddSingleton<CauseDesk>();
builder.Services.AddSingleton(services => new RoutePriorities(Overrides()));
builder.Services.AddSingleton<PriorityDesk>();
builder.Services.AddSingleton(services => new CustomerTypeRanks(Overrides()));
builder.Services.AddSingleton<CustomerTypeDesk>();
builder.Services.AddSingleton(services => new BinCodes(Overrides()));
builder.Services.AddSingleton(services => new BinMeasures(Overrides()));
builder.Services.AddSingleton<BinMasterDesk>();
builder.Services.AddSingleton(services => new BuyerOrders(services.GetRequiredService<Worklist>(), Overrides()));
builder.Services.AddSingleton<PurchasingDesk>();
builder.Services.AddSingleton(services => new ChangeRequests(Overrides()));
builder.Services.AddSingleton<RequestDesk>();
// The import and the runs, by the settings file the command line reads, relative to the content root.
builder.Services.AddSingleton(services => new RunSettings(Path.Combine(builder.Environment.ContentRootPath, lake), Overrides(),
    builder.Configuration["Qms:Settings"] is string file ? Path.Combine(builder.Environment.ContentRootPath, file) : null));
builder.Services.AddSingleton(services => new LakeJobs(Path.Combine(builder.Environment.ContentRootPath, lake), Overrides()));
builder.Services.AddSingleton<RunDesk>();
builder.Services.AddSingleton<FlightApprovals>();
builder.Services.AddSingleton<ApprovalInbox>();
builder.Services.AddSingleton(services => new BacktestStore(Overrides()));
builder.Services.AddSingleton<BacktestDesk>();
builder.Services.AddSingleton<ParameterDesk>();
builder.Services.AddSingleton<DataSummaryDesk>();
builder.Services.AddSingleton<ItemDesk>();
// The acts on a plan and what scenarios are given: the desks the pages ask too.
builder.Services.AddSingleton(services => new LoadingAgreements(Overrides()));
builder.Services.AddSingleton(services => new QMS.Core.Freight.FreightTariffs(Overrides()));
builder.Services.AddSingleton<QMS.Core.Freight.FreightDesk>();
builder.Services.AddSingleton(services => new QMS.Core.Shipments.ShipmentStore(Overrides()));
builder.Services.AddSingleton<QMS.Core.Shipments.ShipmentDesk>();
builder.Services.AddSingleton<QMS.Core.Shipments.CalibrationDesk>();
builder.Services.AddSingleton<QMS.Core.Shipments.LoadingActualsDesk>();
builder.Services.AddSingleton(services => new PlanReleases(Overrides()));
builder.Services.AddSingleton(services => new ProductionOverrides(Overrides()));
builder.Services.AddSingleton<OrdersDesk>();
builder.Services.AddSingleton<ApprovalDesk>();
builder.Services.AddSingleton<LoadingDesk>();
builder.Services.AddSingleton<InputDesk>();
builder.Services.AddSingleton<SafetySuggestions>();
// Who may ask: the planners' accounts, each with a token of its own (qms user token).
builder.Services.AddSingleton(services => new AccountStore(Overrides()));
builder.Services.AddAuthentication(TokenSignIn.Scheme).AddScheme<AuthenticationSchemeOptions, TokenSignIn>(TokenSignIn.Scheme, null);
builder.Services.AddAuthorizationBuilder().SetFallbackPolicy(new AuthorizationPolicyBuilder().RequireAuthenticatedUser().Build());
// Arrow streams are not compressed in themselves (JavaScript's Arrow reads no compressed buffers): HTTP compresses them.
builder.Services.AddResponseCompression(options =>
{
    options.EnableForHttps = true;
    options.MimeTypes = [.. ResponseCompressionDefaults.MimeTypes, ArrowResult.ContentType];
});

WebApplication app = builder.Build();
app.UseResponseCompression();
app.UseAuthentication();
app.UseAuthorization();
app.MapGet("/api/plans/{table}", Plans.Get);
app.MapGet("/api/worklist", Decisions.Worklist);
app.MapGet("/api/decisions", Decisions.List);
app.MapPost("/api/decisions", Decisions.Post).Takes(Right.Orders);
ApproverRoutes.Map(app);
OrderRoutes.Map(app);
InputRoutes.Map(app);
PlannerLists.Map(app);
RunRoutes.Map(app);
// The plan exceptions are tables of the lake (GET /api/plans/plan_exceptions, plan_exception_causes); their causes' words are among these.
MasterRoutes.Map(app);
FreightRoutes.Map(app);
ShipmentRoutes.Map(app);
app.MapGet("/api/scenarios", Scenarios.List);
app.MapPost("/api/scenarios", Scenarios.Create).Takes(Right.Scenarios);
app.MapGet("/api/scenarios/{id:long}", Scenarios.Get);
app.MapGet("/api/scenarios/{id:long}/overlays", Scenarios.Overlays);
app.MapPost("/api/scenarios/{id:long}/overlays", Scenarios.SetOverlays).Takes(Right.Scenarios);
app.MapGet("/api/scenarios/{id:long}/kpis", Scenarios.Kpis);
app.Run();

/// <summary>The application, for the tests' host.</summary>
public partial class Program;
