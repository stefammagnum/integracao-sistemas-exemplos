using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Sinal03.DeadLetterQueue.Consumers;

public class NaiveConsumer : BackgroundService
{
    private readonly RabbitMqConnection _rabbit;
    private readonly ILogger<NaiveConsumer> _logger;

    public NaiveConsumer(RabbitMqConnection rabbit, ILogger<NaiveConsumer> logger)
    {
        _rabbit = rabbit;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var channel = await _rabbit.CreateChannelAsync();
        await channel.QueueDeclareAsync("orders.no-dlq", durable: true, exclusive: false, autoDelete: false);
        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = Encoding.UTF8.GetString(ea.Body.ToArray());
            var order = JsonSerializer.Deserialize<OrderMessage>(body)!;

            try
            {
                ProcessOrder(order);
                _logger.LogInformation("[SEM-DLQ] Pedido {OrderId} processado com sucesso", order.OrderId);
                await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                _logger.LogError("[SEM-DLQ] Pedido {OrderId} falhou: {Error} — devolvendo pra fila (requeue)",
                    order.OrderId, ex.Message);
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
                await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: true);
            }
        };

        await channel.BasicConsumeAsync("orders.no-dlq", autoAck: false, consumer, stoppingToken);
    }

    private static void ProcessOrder(OrderMessage order)
    {
        if (order.Amount <= 0)
            throw new FormatException($"Valor invalido: {order.Amount}");
    }
}
