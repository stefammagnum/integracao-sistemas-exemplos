using Serilog;
using Sinal01.Idempotencia;
using Sinal01.Idempotencia.Consumers;

Log.Logger = new LoggerConfiguration()
    .WriteTo.Console(outputTemplate:
        "[{Timestamp:HH:mm:ss} {Level:u3}] {Message:lj}{NewLine}{Exception}")
    .CreateLogger();

var builder = WebApplication.CreateBuilder(args);
builder.Host.UseSerilog();

builder.Services.AddSingleton<RabbitMqConnection>();
builder.Services.AddSingleton<DatabaseSetup>();
builder.Services.AddHostedService<NaiveConsumer>();
builder.Services.AddHostedService<IdempotentConsumer>();

var app = builder.Build();

var db = app.Services.GetRequiredService<DatabaseSetup>();
await db.InitializeAsync();

app.MapPost("/orders/naive", async (OrderRequest request, RabbitMqConnection rabbit) =>
{
    var orderId = request.OrderId ?? Guid.NewGuid().ToString();
    var message = new OrderMessage(orderId, request.CustomerName, request.Amount);

    await rabbit.PublishAsync("orders.naive", message);
    Log.Information("Pedido {OrderId} publicado na fila naive", orderId);

    return Results.Accepted(value: new { orderId, queue = "orders.naive" });
});

app.MapPost("/orders/idempotent", async (OrderRequest request, RabbitMqConnection rabbit) =>
{
    var orderId = request.OrderId ?? Guid.NewGuid().ToString();
    var message = new OrderMessage(orderId, request.CustomerName, request.Amount);

    await rabbit.PublishAsync("orders.idempotent", message);
    Log.Information("Pedido {OrderId} publicado na fila idempotent", orderId);

    return Results.Accepted(value: new { orderId, queue = "orders.idempotent" });
});

app.Run();

public record OrderRequest(string? OrderId, string CustomerName, decimal Amount);
public record OrderMessage(string OrderId, string CustomerName, decimal Amount);
