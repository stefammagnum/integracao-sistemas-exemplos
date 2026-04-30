using System.Text;
using System.Text.Json;
using Polly;
using Polly.Retry;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Sinal03.DeadLetterQueue.Consumers;

public class DlqConsumer : BackgroundService
{
    private const int MaxRetries = 3;
    private readonly RabbitMqConnection _rabbit;
    private readonly ILogger<DlqConsumer> _logger;
    private readonly ResiliencePipeline _retryPipeline;

    public DlqConsumer(RabbitMqConnection rabbit, ILogger<DlqConsumer> logger)
    {
        _rabbit = rabbit;
        _logger = logger;

        _retryPipeline = new ResiliencePipelineBuilder()
            .AddRetry(new RetryStrategyOptions
            {
                MaxRetryAttempts = MaxRetries,
                BackoffType = DelayBackoffType.Exponential,
                UseJitter = true,
                Delay = TimeSpan.FromMilliseconds(500),
                OnRetry = args =>
                {
                    _logger.LogWarning(
                        "[COM-DLQ] Tentativa {Attempt}/{Max} falhou: {Error} — retentando em {Delay}",
                        args.AttemptNumber + 1, MaxRetries, args.Outcome.Exception?.Message, args.RetryDelay);
                    return ValueTask.CompletedTask;
                }
            })
            .Build();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var channel = await _rabbit.CreateChannelAsync();
        await channel.QueueDeclareAsync("orders.with-dlq", durable: true, exclusive: false, autoDelete: false);
        await channel.QueueDeclareAsync("orders.dlq", durable: true, exclusive: false, autoDelete: false);
        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = Encoding.UTF8.GetString(ea.Body.ToArray());
            var order = JsonSerializer.Deserialize<OrderMessage>(body)!;

            try
            {
                await _retryPipeline.ExecuteAsync(_ =>
                {
                    ProcessOrder(order);
                    return ValueTask.CompletedTask;
                }, stoppingToken);

                _logger.LogInformation("[COM-DLQ] Pedido {OrderId} processado com sucesso", order.OrderId);
                await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                _logger.LogError(
                    "[COM-DLQ] Pedido {OrderId} falhou {Max}x — enviando para DLQ",
                    order.OrderId, MaxRetries);

                var dlqProps = new BasicProperties
                {
                    Persistent = true,
                    Headers = new Dictionary<string, object?>
                    {
                        ["x-original-queue"] = "orders.with-dlq"u8.ToArray(),
                        ["x-error"] = Encoding.UTF8.GetBytes(ex.Message)
                    }
                };
                await channel.BasicPublishAsync("", "orders.dlq", mandatory: false, dlqProps, ea.Body);
                await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
            }
        };

        await channel.BasicConsumeAsync("orders.with-dlq", autoAck: false, consumer, stoppingToken);
    }

    private static void ProcessOrder(OrderMessage order)
    {
        if (order.Amount <= 0)
            throw new FormatException($"Valor invalido: {order.Amount}");
    }
}
