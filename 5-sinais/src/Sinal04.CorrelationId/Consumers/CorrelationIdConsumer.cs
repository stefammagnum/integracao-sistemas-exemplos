using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Sinal04.CorrelationId.Consumers;

public class CorrelationIdConsumer : BackgroundService
{
    private readonly RabbitMqConnection _rabbit;
    private readonly ILogger<CorrelationIdConsumer> _logger;

    public CorrelationIdConsumer(RabbitMqConnection rabbit, ILogger<CorrelationIdConsumer> logger)
    {
        _rabbit = rabbit;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var channel = await _rabbit.CreateChannelAsync();
        await channel.QueueDeclareAsync("orders.with-correlation", durable: true, exclusive: false, autoDelete: false);
        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = Encoding.UTF8.GetString(ea.Body.ToArray());
            var order = JsonSerializer.Deserialize<OrderMessage>(body)!;
            var cid = ExtractCorrelationId(ea.BasicProperties);

            try
            {
                await SimulatePipeline(order, cid);
                await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                _logger.LogError("[COM-CID] cid={CorrelationId} [notifications] falha ao enviar email: {Error}",
                    cid, ex.Message);
                await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
            }
        };

        await channel.BasicConsumeAsync("orders.with-correlation", autoAck: false, consumer, stoppingToken);
    }

    private static string ExtractCorrelationId(IReadOnlyBasicProperties properties)
    {
        if (properties.Headers?.TryGetValue("x-correlation-id", out var value) == true && value is byte[] bytes)
            return Encoding.UTF8.GetString(bytes);

        return Guid.NewGuid().ToString("N")[..8];
    }

    private async Task SimulatePipeline(OrderMessage order, string cid)
    {
        _logger.LogInformation("[COM-CID] cid={CorrelationId} [gateway]       request received /orders", cid);
        await Task.Delay(80);
        _logger.LogInformation("[COM-CID] cid={CorrelationId} [gateway]       forwarding to orders-svc", cid);

        await Task.Delay(80);
        _logger.LogInformation("[COM-CID] cid={CorrelationId} [orders]        processing order {OrderId}",
            cid, order.OrderId);
        await Task.Delay(80);
        _logger.LogInformation("[COM-CID] cid={CorrelationId} [orders]        order validated", cid);

        await Task.Delay(80);
        _logger.LogInformation("[COM-CID] cid={CorrelationId} [payments]      charging customer {CustomerName}",
            cid, order.CustomerName);
        await Task.Delay(80);
        _logger.LogInformation("[COM-CID] cid={CorrelationId} [payments]      payment approved", cid);

        await Task.Delay(80);
        _logger.LogInformation("[COM-CID] cid={CorrelationId} [inventory]     reserving stock for order {OrderId}",
            cid, order.OrderId);
        if (order.Amount > 1000)
            _logger.LogWarning("[COM-CID] cid={CorrelationId} [inventory]     low stock warning", cid);

        await Task.Delay(80);
        if (order.CustomerName == "Carlos")
            throw new TimeoutException("smtp timeout after 30s");

        _logger.LogInformation("[COM-CID] cid={CorrelationId} [notifications] confirmation email sent", cid);
    }
}
