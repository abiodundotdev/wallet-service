using Azure.Monitor.OpenTelemetry.Exporter;
using Microsoft.AspNetCore.Diagnostics;
using Microsoft.EntityFrameworkCore;
using OpenTelemetry.Logs;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using WalletService.Api.Endpoints;
using WalletService.Api.Infrastructure;
using WalletService.Domain;

var builder = WebApplication.CreateBuilder(args);

var cs = builder.Configuration.GetConnectionString("Wallets") ?? "Host=localhost;Database=wallets;Username=wallets;Password=wallets";
builder.Services.AddDbContext<WalletDbContext>(o =>
{
    if (builder.Configuration["Database:Provider"] == "Sqlite") o.UseSqlite(cs); else o.UseNpgsql(cs);
});

builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton(builder.Configuration.GetSection("Kafka:Topics").Get<WalletTopics>() ?? new WalletTopics());
builder.Services.AddSingleton<WalletLocks>();
builder.Services.AddSingleton<WalletMetrics>();
builder.Services.AddScoped<WalletOperations>();

builder.Services.AddKafkaMessaging(builder.Configuration);
builder.Services.AddKafkaConsumer<CollectionsHandler>(builder.Configuration, builder.Configuration["Kafka:Topics:Collections"] ?? "mobile-money.collections");
builder.Services.AddServiceBusTransport<CollectionsHandler>(builder.Configuration, "mobile-money.collections"); // Azure Service Bus when configured
builder.Services.AddSingleton<OutboxDispatcher>();
if (builder.Configuration["Outbox:Enabled"] != "false")
    builder.Services.AddHostedService(sp => sp.GetRequiredService<OutboxDispatcher>());

builder.Services.AddProblemDetails();
builder.Services.AddOpenApi();
builder.Services.AddHealthChecks().AddDbContextCheck<WalletDbContext>("database", tags: ["ready"]);

// Telemetry: traces (HTTP, Kafka publish and consume), metrics (HTTP, .NET runtime, wallet counters, lock wait)
// and logs over OTLP; JSON logs on stdout with trace ids.
builder.Logging.AddJsonConsole(o => o.IncludeScopes = true);
builder.Logging.AddOpenTelemetry(o => { o.IncludeFormattedMessage = true; o.IncludeScopes = true; });
// Application Insights: set APPLICATIONINSIGHTS_CONNECTION_STRING and traces, metrics and logs are exported there too.
var appInsights = builder.Configuration["APPLICATIONINSIGHTS_CONNECTION_STRING"];
builder.Services.AddOpenTelemetry()
    .ConfigureResource(r => r.AddService("wallet-service", serviceVersion: "1.0.0"))
    .WithTracing(t => { t.AddAspNetCoreInstrumentation().AddHttpClientInstrumentation().AddSource(KafkaTelemetry.SourceName).AddSource("Azure.Messaging.ServiceBus.*").AddOtlpExporter(); if (!string.IsNullOrWhiteSpace(appInsights)) t.AddAzureMonitorTraceExporter(o => o.ConnectionString = appInsights); })
    .WithMetrics(m => { m.AddAspNetCoreInstrumentation().AddHttpClientInstrumentation().AddRuntimeInstrumentation().AddMeter(WalletMetrics.MeterName).AddOtlpExporter(); if (!string.IsNullOrWhiteSpace(appInsights)) m.AddAzureMonitorMetricExporter(o => o.ConnectionString = appInsights); })
    .WithLogging(l => { l.AddOtlpExporter(); if (!string.IsNullOrWhiteSpace(appInsights)) l.AddAzureMonitorLogExporter(o => o.ConnectionString = appInsights); });

var app = builder.Build();

// Rule and conflict failures become RFC 7807 problem responses instead of 500s.
app.UseExceptionHandler(e => e.Run(async ctx =>
{
    var ex = ctx.Features.Get<IExceptionHandlerFeature>()?.Error;
    var (status, title) = ex switch
    {
        InsufficientFundsException => (StatusCodes.Status422UnprocessableEntity, "Insufficient funds"),
        WalletRuleException => (StatusCodes.Status422UnprocessableEntity, "Wallet rule violated"),
        IdempotencyConflictException => (StatusCodes.Status409Conflict, "Idempotency key reused"),
        WalletNotFoundException or HoldNotFoundException => (StatusCodes.Status404NotFound, "Not found"),
        BadHttpRequestException => (StatusCodes.Status400BadRequest, "Bad request"),
        _ => (StatusCodes.Status500InternalServerError, "Unexpected error"),
    };
    ctx.Response.StatusCode = status;
    await Results.Problem(title: title, detail: status == 500 ? null : ex?.Message, statusCode: status).ExecuteAsync(ctx);
}));

using (var scope = app.Services.CreateScope())
    scope.ServiceProvider.GetRequiredService<WalletDbContext>().Database.EnsureCreated();

app.MapOpenApi();
app.MapHealthChecks("/health/live", new() { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new() { Predicate = c => c.Tags.Contains("ready") });
app.MapWalletEndpoints();
app.Run();

public partial class Program;
