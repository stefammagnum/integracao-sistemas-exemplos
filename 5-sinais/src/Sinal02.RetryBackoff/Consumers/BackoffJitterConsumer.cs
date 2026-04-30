using System.Text;
using System.Text.Json;
using Polly;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Sinal02.RetryBackoff.Consumers;

public class BackoffJitterConsumer : BackgroundService
{
    private readonly RabbitMqConnection _rabbit;
    private readonly DownstreamSimulator _downstream;
    private readonly ILogger<BackoffJitterConsumer> _logger;

    public BackoffJitterConsumer(RabbitMqConnection rabbit, DownstreamSimulator downstream,
        ILogger<BackoffJitterConsumer> logger)
    {
        _rabbit = rabbit;
        _downstream = downstream;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var channel = await _rabbit.CreateChannelAsync();
        await channel.QueueDeclareAsync("orders.backoff-jitter", durable: true, exclusive: false, autoDelete: false);

        var retryPolicy = Policy
            .Handle<HttpRequestException>()
            .WaitAndRetryAsync(
                retryCount: 5,
                sleepDurationProvider: attempt =>
                    TimeSpan.FromSeconds(Math.Pow(2, attempt))
                    + TimeSpan.FromMilliseconds(Random.Shared.Next(0, 2000)),
                onRetry: (_, delay, attempt, _) =>
                    _logger.LogWarning(
                        "[BACKOFF] Tentativa #{Attempt} falhou — proximo retry em {Delay:F1}s (backoff + jitter)",
                        attempt, delay.TotalSeconds)
            );

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = Encoding.UTF8.GetString(ea.Body.ToArray());
            var order = JsonSerializer.Deserialize<OrderMessage>(body)!;

            try
            {
                await retryPolicy.ExecuteAsync(() => _downstream.ProcessOrderAsync(order.OrderId));
                _logger.LogInformation("[BACKOFF] Pedido {OrderId} processado com sucesso", order.OrderId);
            }
            catch (HttpRequestException)
            {
                _logger.LogError("[BACKOFF] Pedido {OrderId} falhou apos 5 tentativas — descartando", order.OrderId);
            }

            await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
        };

        await channel.BasicConsumeAsync("orders.backoff-jitter", autoAck: false, consumer, stoppingToken);
    }
}
