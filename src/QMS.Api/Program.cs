using Microsoft.AspNetCore.ResponseCompression;
using QMS.Api;
using QMS.Core.Storage;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

// The lake the plans are read from (`qms` writes it: [lake] path in qms.toml), relative to the content root.
string lake = builder.Configuration["Qms:Lake"]
    ?? throw new InvalidOperationException("Qms:Lake is not set: the path of the plans' lake (appsettings.json, QMS__Lake or --Qms:Lake).");
builder.Services.AddSingleton(new PlanLake(Path.Combine(builder.Environment.ContentRootPath, lake)));
// Arrow streams are not compressed in themselves (JavaScript's Arrow reads no compressed buffers): HTTP compresses them.
builder.Services.AddResponseCompression(options =>
{
    options.EnableForHttps = true;
    options.MimeTypes = [.. ResponseCompressionDefaults.MimeTypes, ArrowResult.ContentType];
});

WebApplication app = builder.Build();
app.UseResponseCompression();
app.MapGet("/api/plans/{table}", Plans.Get);
app.Run();

/// <summary>The application, for the tests' host.</summary>
public partial class Program;
