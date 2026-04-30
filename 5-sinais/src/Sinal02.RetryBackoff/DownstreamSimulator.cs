namespace Sinal02.RetryBackoff;

public class DownstreamSimulator
{
    private DateTime _unstableUntil = DateTime.MinValue;
    private readonly ILogger<DownstreamSimulator> _logger;

    public DownstreamSimulator(ILogger<DownstreamSimulator> logger)
    {
        _logger = logger;
    }

    public Task ProcessOrderAsync(string orderId)
    {
        if (DateTime.UtcNow < _unstableUntil)
        {
            _logger.LogError("[DOWNSTREAM] Falha ao processar {OrderId} — servico indisponivel (503)", orderId);
            throw new HttpRequestException("Downstream retornou 503 Service Unavailable");
        }

        _logger.LogInformation("[DOWNSTREAM] Pedido {OrderId} processado com sucesso", orderId);
        return Task.CompletedTask;
    }

    public void SetUnstable(TimeSpan duration)
    {
        _unstableUntil = DateTime.UtcNow + duration;
    }

    public void SetStable()
    {
        _unstableUntil = DateTime.MinValue;
    }
}
