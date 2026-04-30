using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Sinal02.RetryBackoff.Consumers;

public class NaiveRetryConsumer : BackgroundService
{
    private readonly RabbitMqConnection _rabbit;
    private readonly DownstreamSimulator _downstream;
    private readonly ILogger<NaiveRetryConsumer> _logger;

    public NaiveRetryConsumer(RabbitMqConnection rabbit, DownstreamSimulator downstream,
        ILogger<NaiveRetryConsumer> logger)
    {
        _rabbit = rabbit;
        _downstream = downstream;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var channel = await _rabbit.CreateChannelAsync();
        await channel.QueueDeclareAsync("orders.naive-retry", durable: true, exclusive: false, autoDelete: false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = Encoding.UTF8.GetString(ea.Body.ToArray());
            var order = JsonSerializer.Deserialize<OrderMessage>(body)!;

            var attempt = 0;
            while (!stoppingToken.IsCancellationRequested)
            {
                attempt++;
                try
                {
                    await _downstream.ProcessOrderAsync(order.OrderId);
                    _logger.LogInformation("[NAIVE-RETRY] Pedido {OrderId} processado na tentativa #{Attempt}",
                        order.OrderId, attempt);
                    break;
                }
                catch (HttpRequestException)
                {
                    _logger.LogWarning("[NAIVE-RETRY] Tentativa #{Attempt} falhou para {OrderId} — retry em 1s (fixo)",
                        attempt, order.OrderId);
                    await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                }
            }

            await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
        };

        await channel.BasicConsumeAsync("orders.naive-retry", autoAck: false, consumer, stoppingToken);
    }
}
