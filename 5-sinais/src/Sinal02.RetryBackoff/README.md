# Sinal 02 — Retry sem backoff e sem jitter

Demonstra a diferença entre retry fixo (DDoS em si mesmo) e exponential backoff com jitter (carga distribuída).

## Pré-requisitos

- [.NET 10 SDK](https://dotnet.microsoft.com/download)
- [Docker Desktop](https://www.docker.com/products/docker-desktop)

## Como rodar

```bash
# Na raiz do projeto 5-sinais
docker compose up -d

cd src/Sinal02.RetryBackoff
dotnet run
```

A aplicação sobe na porta **5051**.

## Como fazer o demo

### 1. Torne o downstream instável

```bash
curl -X POST "http://localhost:5051/downstream/unstable?seconds=30"
```

### 2. Envie um pedido para cada consumer

```bash
# Consumer NAIVE — retry fixo a cada 1s
curl -X POST http://localhost:5051/orders/naive-retry \
  -H "Content-Type: application/json" \
  -d '{"orderId": "pedido-456", "customerName": "Carlos", "amount": 250.00}'

# Consumer com BACKOFF + JITTER — intervalos crescentes com variação
curl -X POST http://localhost:5051/orders/backoff-jitter \
  -H "Content-Type: application/json" \
  -d '{"orderId": "pedido-456", "customerName": "Carlos", "amount": 250.00}'
```

### 3. Observe os logs

- `[NAIVE-RETRY]` — bombardeia a cada 1s, ~30 tentativas em 30s
- `[BACKOFF]` — espaça 2s, 4s, 8s, 16s com jitter aleatório, no máximo 5 tentativas

### 4. (Opcional) Force a recuperação

```bash
curl -X POST http://localhost:5051/downstream/stable
```

## Estrutura

| Arquivo | Papel |
|---------|-------|
| `Consumers/NaiveRetryConsumer.cs` | Retry fixo 1s, sem limite — o padrão **ruim** |
| `Consumers/BackoffJitterConsumer.cs` | Polly com backoff exponencial + jitter — o padrão **correto** |
| `DownstreamSimulator.cs` | Simula serviço downstream com instabilidade controlável |
| `Program.cs` | Endpoints HTTP para publicar mensagens e controlar o downstream |

## Fórmula do backoff

```
delay = 2^tentativa + random(0, 2000ms)
```

| Tentativa | Base | Com jitter (exemplo) |
|-----------|------|----------------------|
| 1 | 2s | 2.0s – 4.0s |
| 2 | 4s | 4.0s – 6.0s |
| 3 | 8s | 8.0s – 10.0s |
| 4 | 16s | 16.0s – 18.0s |
| 5 | 32s | 32.0s – 34.0s |
