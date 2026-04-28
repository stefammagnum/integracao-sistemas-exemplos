using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Sinal01.Idempotencia.Consumers;

public class IdempotentConsumer : BackgroundService
{
    private readonly RabbitMqConnection _rabbit;
    private readonly DatabaseSetup _db;
    private readonly ILogger<IdempotentConsumer> _logger;

    public IdempotentConsumer(RabbitMqConnection rabbit, DatabaseSetup db, ILogger<IdempotentConsumer> logger)
    {
        _rabbit = rabbit;
        _db = db;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var channel = await _rabbit.CreateChannelAsync();
        await channel.QueueDeclareAsync("orders.idempotent", durable: true, exclusive: false, autoDelete: false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = Encoding.UTF8.GetString(ea.Body.ToArray());
            var order = JsonSerializer.Deserialize<OrderMessage>(body)!;
            var idempotencyKey = BuildIdempotencyKey(order);

            await using var conn = _db.CreateConnection();
            await conn.OpenAsync(stoppingToken);
            await using var tx = await conn.BeginTransactionAsync(stoppingToken);

            if (await WasAlreadyProcessedAsync(idempotencyKey, tx, stoppingToken))
            {
                _logger.LogInformation("[IDEMPOTENT] Pedido {OrderId} já processado (key: {Key}) — ignorando duplicata",
                    order.OrderId, idempotencyKey);
                await tx.RollbackAsync(stoppingToken);
                await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
                return;
            }

            await SaveOrderAsync(order, tx, stoppingToken);
            await MarkAsProcessedAsync(idempotencyKey, tx, stoppingToken);
            await tx.CommitAsync(stoppingToken);

            _logger.LogInformation("[IDEMPOTENT] Pedido {OrderId} processado com sucesso — valor {Amount:C}",
                order.OrderId, order.Amount);

            await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
        };

        await channel.BasicConsumeAsync("orders.idempotent", autoAck: false, consumer, stoppingToken);
    }

    private static string BuildIdempotencyKey(OrderMessage order)
    {
        var raw = $"{order.OrderId}|{order.CustomerName}|{order.Amount}";
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(raw));
        return Convert.ToHexStringLower(hash);
    }

    private static async Task<bool> WasAlreadyProcessedAsync(
        string messageId, NpgsqlTransaction tx, CancellationToken ct)
    {
        await using var cmd = tx.Connection!.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "SELECT COUNT(1) FROM processed_messages WHERE message_id = $1";
        cmd.Parameters.AddWithValue(messageId);
        return (long)(await cmd.ExecuteScalarAsync(ct))! > 0;
    }

    private static async Task SaveOrderAsync(
        OrderMessage order, NpgsqlTransaction tx, CancellationToken ct)
    {
        await using var cmd = tx.Connection!.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "INSERT INTO orders_idempotent (order_id, customer_name, amount) VALUES ($1, $2, $3)";
        cmd.Parameters.AddWithValue(order.OrderId);
        cmd.Parameters.AddWithValue(order.CustomerName);
        cmd.Parameters.AddWithValue(order.Amount);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task MarkAsProcessedAsync(
        string messageId, NpgsqlTransaction tx, CancellationToken ct)
    {
        await using var cmd = tx.Connection!.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "INSERT INTO processed_messages (message_id) VALUES ($1)";
        cmd.Parameters.AddWithValue(messageId);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
