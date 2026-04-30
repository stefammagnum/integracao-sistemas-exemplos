using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Sinal04.CorrelationId.Consumers;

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
        await channel.QueueDeclareAsync("orders.without-correlation", durable: true, exclusive: false, autoDelete: false);
        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = Encoding.UTF8.GetString(ea.Body.ToArray());
            var order = JsonSerializer.Deserialize<OrderMessage>(body)!;

            try
            {
                await SimulatePipeline(order);
                await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                _logger.LogError("[SEM-CID] [notifications] falha ao enviar email: {Error}", ex.Message);
                await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
            }
        };

        await channel.BasicConsumeAsync("orders.without-correlation", autoAck: false, consumer, stoppingToken);
    }

    private async Task SimulatePipeline(OrderMessage order)
    {
        _logger.LogInformation("[SEM-CID] [gateway]       request received /orders");
        await Task.Delay(80);
        _logger.LogInformation("[SEM-CID] [gateway]       forwarding to orders-svc");

        await Task.Delay(80);
        _logger.LogInformation("[SEM-CID] [orders]        processing order {OrderId}", order.OrderId);
        await Task.Delay(80);
        _logger.LogInformation("[SEM-CID] [orders]        order validated");

        await Task.Delay(80);
        _logger.LogInformation("[SEM-CID] [payments]      charging customer {CustomerName}", order.CustomerName);
        await Task.Delay(80);
        _logger.LogInformation("[SEM-CID] [payments]      payment approved");

        await Task.Delay(80);
        _logger.LogInformation("[SEM-CID] [inventory]     reserving stock for order {OrderId}", order.OrderId);
        if (order.Amount > 1000)
            _logger.LogWarning("[SEM-CID] [inventory]     low stock warning");

        await Task.Delay(80);
        if (order.CustomerName == "Carlos")
            throw new TimeoutException("smtp timeout after 30s");

        _logger.LogInformation("[SEM-CID] [notifications] confirmation email sent");
    }
}
