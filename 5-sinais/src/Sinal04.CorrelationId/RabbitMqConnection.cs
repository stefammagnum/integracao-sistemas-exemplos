using System.Text;
using System.Text.Json;
using RabbitMQ.Client;

namespace Sinal04.CorrelationId;

public class RabbitMqConnection : IAsyncDisposable
{
    private readonly IConnection _connection;
    private readonly IChannel _channel;

    public RabbitMqConnection(IConfiguration config)
    {
        var factory = new ConnectionFactory
        {
            HostName = config.GetValue("RabbitMq:Host", "localhost")!,
            Port = config.GetValue("RabbitMq:Port", 5672),
            UserName = config.GetValue("RabbitMq:User", "guest")!,
            Password = config.GetValue("RabbitMq:Password", "guest")!
        };

        _connection = factory.CreateConnectionAsync().GetAwaiter().GetResult();
        _channel = _connection.CreateChannelAsync().GetAwaiter().GetResult();
    }

    public async Task PublishAsync<T>(string queue, T message, IDictionary<string, object?>? headers = null)
    {
        await _channel.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false);

        var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(message));
        var props = new BasicProperties
        {
            Persistent = true,
            Headers = headers
        };

        await _channel.BasicPublishAsync("", queue, mandatory: false, props, body);
    }

    public async Task<IChannel> CreateChannelAsync()
    {
        return await _connection.CreateChannelAsync();
    }

    public async ValueTask DisposeAsync()
    {
        await _channel.CloseAsync();
        await _connection.CloseAsync();
    }
}
