using System.Text;
using System.Text.Json;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Sinal01.Idempotencia.Consumers;

public class NaiveConsumer : BackgroundService
{
    private readonly RabbitMqConnection _rabbit;
    private readonly DatabaseSetup _db;
    private readonly ILogger<NaiveConsumer> _logger;

    public NaiveConsumer(RabbitMqConnection rabbit, DatabaseSetup db, ILogger<NaiveConsumer> logger)
    {
        _rabbit = rabbit;
        _db = db;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var channel = await _rabbit.CreateChannelAsync();
        await channel.QueueDeclareAsync("orders.naive", durable: true, exclusive: false, autoDelete: false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = Encoding.UTF8.GetString(ea.Body.ToArray());
            var order = JsonSerializer.Deserialize<OrderMessage>(body)!;

            await SaveOrderAsync(order, stoppingToken);

            _logger.LogWarning("[NAIVE] Pedido {OrderId} processado — valor {Amount:C}",
                order.OrderId, order.Amount);

            await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
        };

        await channel.BasicConsumeAsync("orders.naive", autoAck: false, consumer, stoppingToken);
    }

    // ❌ SEM VERIFICAÇÃO — processa toda mensagem que chega, inclusive duplicatas
    private async Task SaveOrderAsync(OrderMessage order, CancellationToken ct)
    {
        await using var conn = _db.CreateConnection();
        await conn.OpenAsync(ct);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "INSERT INTO orders_naive (order_id, customer_name, amount) VALUES ($1, $2, $3)";
        cmd.Parameters.AddWithValue(order.OrderId);
        cmd.Parameters.AddWithValue(order.CustomerName);
        cmd.Parameters.AddWithValue(order.Amount);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
