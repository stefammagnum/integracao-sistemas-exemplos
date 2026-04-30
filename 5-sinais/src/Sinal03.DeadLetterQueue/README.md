# Sinal 03 — Sem Dead Letter Queue

Demonstra como uma mensagem inválida trava a fila inteira quando não há DLQ, e como a DLQ desvia o problema mantendo o fluxo principal funcionando.

## Pré-requisitos

- [.NET 10 SDK](https://dotnet.microsoft.com/download)
- [Docker Desktop](https://www.docker.com/products/docker-desktop)

## Como rodar

```bash
# Na raiz do projeto 5-sinais
docker compose up -d

cd src/Sinal03.DeadLetterQueue
dotnet run
```

A aplicação sobe na porta **5052**.

## Como fazer o demo

### 1. Envie uma mensagem válida para ambas as filas

```bash
curl -X POST http://localhost:5052/orders/no-dlq \
  -H "Content-Type: application/json" \
  -d '{"orderId": "pedido-ok", "customerName": "Maria", "amount": 500.00}'

curl -X POST http://localhost:5052/orders/with-dlq \
  -H "Content-Type: application/json" \
  -d '{"orderId": "pedido-ok", "customerName": "Maria", "amount": 500.00}'
```

Ambas processam normalmente.

### 2. Envie uma mensagem "poison" (amount negativo)

```bash
curl -X POST http://localhost:5052/orders/no-dlq \
  -H "Content-Type: application/json" \
  -d '{"orderId": "pedido-poison", "customerName": "Carlos", "amount": -100.00}'

curl -X POST http://localhost:5052/orders/with-dlq \
  -H "Content-Type: application/json" \
  -d '{"orderId": "pedido-poison", "customerName": "Carlos", "amount": -100.00}'
```

Observe nos logs:
- `[SEM-DLQ]` — fica em loop infinito reprocessando a mensagem, a cada 2s
- `[COM-DLQ]` — tenta 3 vezes, envia para `orders.dlq`, segue em frente

### 3. Envie outra mensagem válida

```bash
curl -X POST http://localhost:5052/orders/no-dlq \
  -H "Content-Type: application/json" \
  -d '{"orderId": "pedido-seguinte", "customerName": "Ana", "amount": 300.00}'

curl -X POST http://localhost:5052/orders/with-dlq \
  -H "Content-Type: application/json" \
  -d '{"orderId": "pedido-seguinte", "customerName": "Ana", "amount": 300.00}'
```

- `[SEM-DLQ]` — **nunca processa** (fila travada pela mensagem poison)
- `[COM-DLQ]` — processa normalmente

## Estrutura

| Arquivo | Papel |
|---------|-------|
| `Consumers/NaiveConsumer.cs` | Nack com requeue — mensagem inválida trava a fila (prefetch=1) |
| `Consumers/DlqConsumer.cs` | Após 3 falhas, envia para `orders.dlq` e continua |
| `Program.cs` | Endpoints HTTP para publicar mensagens |

## Como funciona o DLQ neste exemplo

```
Mensagem chega → Consumer tenta processar
                  ├── Sucesso → ack
                  └── Falha
                       ├── retry < 3 → republica com header x-retry-count++
                       └── retry >= 3 → publica em orders.dlq + ack
```

A mensagem na DLQ carrega metadados:
- `x-retry-count` — quantas vezes foi tentada
- `x-original-queue` — de qual fila veio
- `x-error` — mensagem do último erro
