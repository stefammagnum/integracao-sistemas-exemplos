using Serilog;
using Sinal02.RetryBackoff;
using Sinal02.RetryBackoff.Consumers;

Log.Logger = new LoggerConfiguration()
    .WriteTo.Console(outputTemplate:
        "[{Timestamp:HH:mm:ss.fff} {Level:u3}] {Message:lj}{NewLine}{Exception}")
    .CreateLogger();

var builder = WebApplication.CreateBuilder(args);
builder.Host.UseSerilog();

builder.Services.AddSingleton<RabbitMqConnection>();
builder.Services.AddSingleton<DownstreamSimulator>();
builder.Services.AddHostedService<NaiveRetryConsumer>();
builder.Services.AddHostedService<BackoffJitterConsumer>();

var app = builder.Build();

app.MapPost("/orders/naive-retry", async (OrderRequest request, RabbitMqConnection rabbit) =>
{
    var orderId = request.OrderId ?? Guid.NewGuid().ToString();
    var message = new OrderMessage(orderId, request.CustomerName, request.Amount);

    await rabbit.PublishAsync("orders.naive-retry", message);
    Log.Information("Pedido {OrderId} publicado na fila naive-retry", orderId);

    return Results.Accepted(value: new { orderId, queue = "orders.naive-retry" });
});

app.MapPost("/orders/backoff-jitter", async (OrderRequest request, RabbitMqConnection rabbit) =>
{
    var orderId = request.OrderId ?? Guid.NewGuid().ToString();
    var message = new OrderMessage(orderId, request.CustomerName, request.Amount);

    await rabbit.PublishAsync("orders.backoff-jitter", message);
    Log.Information("Pedido {OrderId} publicado na fila backoff-jitter", orderId);

    return Results.Accepted(value: new { orderId, queue = "orders.backoff-jitter" });
});

app.MapPost("/downstream/unstable", (int? seconds, DownstreamSimulator downstream) =>
{
    var duration = TimeSpan.FromSeconds(seconds ?? 30);
    downstream.SetUnstable(duration);
    Log.Warning("Downstream instavel pelos proximos {Seconds}s", duration.TotalSeconds);
    return Results.Ok(new { status = "unstable", duration = duration.TotalSeconds });
});

app.MapPost("/downstream/stable", (DownstreamSimulator downstream) =>
{
    downstream.SetStable();
    Log.Information("Downstream estavel");
    return Results.Ok(new { status = "stable" });
});

app.Run();

public record OrderRequest(string? OrderId, string CustomerName, decimal Amount);
public record OrderMessage(string OrderId, string CustomerName, decimal Amount);
