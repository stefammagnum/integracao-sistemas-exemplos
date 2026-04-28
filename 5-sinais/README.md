# 5 Sinais de que sua Integração vai Quebrar em Produção

Exemplos práticos em C# / .NET 10 que acompanham o vídeo da Semana 1.

## Pré-requisitos

- [.NET 10 SDK](https://dotnet.microsoft.com/download)
- [Docker Desktop](https://www.docker.com/products/docker-desktop)

## Como rodar

### 1. Subir a infraestrutura

```bash
docker compose up -d
```

Isso inicia:
- **RabbitMQ** em `localhost:5672` (management UI em `localhost:15672`)
- **PostgreSQL** em `localhost:5432` (database: `sinais`)

### 2. Rodar um exemplo

```bash
cd src/Sinal01.Idempotencia
dotnet run
```

### 3. Testar

**Enviar um pedido normal:**
```bash
curl -X POST http://localhost:5000/orders \
  -H "Content-Type: application/json" \
  -d '{"customerName": "João", "amount": 150.00}'
```

**Simular mensagem duplicada (3x o mesmo pedido):**
```bash
curl -X POST http://localhost:5000/orders/duplicate \
  -H "Content-Type: application/json" \
  -d '{"customerName": "Maria", "amount": 500.00}'
```

Observe nos logs:
- `[NAIVE]` processa as 3 mensagens — **cobra 3x**
- `[IDEMPOTENT]` processa 1 e ignora as duplicatas

## Estrutura dos exemplos

| Pasta | Sinal | Conceito |
|-------|-------|----------|
| `Sinal01.Idempotencia` | #1 | Consumer idempotente com check no banco |
| `Sinal02.RetryBackoff` | #2 | Polly com exponential backoff + jitter |
| `Sinal03.DeadLetterQueue` | #3 | RabbitMQ DLQ + error handler |
| `Sinal04.CorrelationId` | #4 | Middleware ASP.NET + propagação |
| `Sinal05.HappyPath` | #5 | Timeout + threadpool exhaustion |
