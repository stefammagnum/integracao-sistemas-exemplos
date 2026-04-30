using System.Text;
using Serilog;
using Sinal04.CorrelationId;
using Sinal04.CorrelationId.Consumers;

Log.Logger = new LoggerConfiguration()
    .WriteTo.Console(outputTemplate:
        "[{Timestamp:HH:mm:ss.fff} {Level:u3}] {Message:lj}{NewLine}{Exception}")
    .CreateLogger();

var builder = WebApplication.CreateBuilder(args);
builder.Host.UseSerilog();

builder.Services.AddSingleton<RabbitMqConnection>();
builder.Services.AddHostedService<NaiveConsumer>();
builder.Services.AddHostedService<CorrelationIdConsumer>();

var app = builder.Build();

app.MapPost("/orders/without-correlation", async (OrderRequest request, RabbitMqConnection rabbit) =>
{
    var orderId = request.OrderId ?? Guid.NewGuid().ToString();
    var message = new OrderMessage(orderId, request.CustomerName, request.Amount);

    await rabbit.PublishAsync("orders.without-correlation", message);
    Log.Information("Pedido {OrderId} publicado na fila without-correlation", orderId);

    return Results.Accepted(value: new { orderId, queue = "orders.without-correlation" });
});

app.MapPost("/orders/with-correlation", async (OrderRequest request, RabbitMqConnection rabbit) =>
{
    var orderId = request.OrderId ?? Guid.NewGuid().ToString();
    var correlationId = Guid.NewGuid().ToString("N")[..8];
    var message = new OrderMessage(orderId, request.CustomerName, request.Amount);

    var headers = new Dictionary<string, object?>
    {
        ["x-correlation-id"] = Encoding.UTF8.GetBytes(correlationId)
    };

    await rabbit.PublishAsync("orders.with-correlation", message, headers);
    Log.Information("Pedido {OrderId} publicado na fila with-correlation (correlation_id={CorrelationId})",
        orderId, correlationId);

    return Results.Accepted(value: new { orderId, correlationId, queue = "orders.with-correlation" });
});

app.Run();

public record OrderRequest(string? OrderId, string CustomerName, decimal Amount);
public record OrderMessage(string OrderId, string CustomerName, decimal Amount);
