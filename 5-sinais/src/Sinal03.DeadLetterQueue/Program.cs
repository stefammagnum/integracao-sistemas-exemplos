using Serilog;
using Sinal03.DeadLetterQueue;
using Sinal03.DeadLetterQueue.Consumers;

Log.Logger = new LoggerConfiguration()
    .WriteTo.Console(outputTemplate:
        "[{Timestamp:HH:mm:ss.fff} {Level:u3}] {Message:lj}{NewLine}{Exception}")
    .CreateLogger();

var builder = WebApplication.CreateBuilder(args);
builder.Host.UseSerilog();

builder.Services.AddSingleton<RabbitMqConnection>();
builder.Services.AddHostedService<NaiveConsumer>();
builder.Services.AddHostedService<DlqConsumer>();

var app = builder.Build();

app.MapPost("/orders/no-dlq", async (OrderRequest request, RabbitMqConnection rabbit) =>
{
    var orderId = request.OrderId ?? Guid.NewGuid().ToString();
    var message = new OrderMessage(orderId, request.CustomerName, request.Amount);

    await rabbit.PublishAsync("orders.no-dlq", message);
    Log.Information("Pedido {OrderId} publicado na fila no-dlq", orderId);

    return Results.Accepted(value: new { orderId, queue = "orders.no-dlq" });
});

app.MapPost("/orders/with-dlq", async (OrderRequest request, RabbitMqConnection rabbit) =>
{
    var orderId = request.OrderId ?? Guid.NewGuid().ToString();
    var message = new OrderMessage(orderId, request.CustomerName, request.Amount);

    await rabbit.PublishAsync("orders.with-dlq", message);
    Log.Information("Pedido {OrderId} publicado na fila with-dlq", orderId);

    return Results.Accepted(value: new { orderId, queue = "orders.with-dlq" });
});

app.Run();

public record OrderRequest(string? OrderId, string CustomerName, decimal Amount);
public record OrderMessage(string OrderId, string CustomerName, decimal Amount);
