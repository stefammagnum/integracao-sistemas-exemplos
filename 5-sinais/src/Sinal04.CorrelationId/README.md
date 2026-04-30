# Sinal 04 — Sem Correlation ID

Demonstra como logs de múltiplos serviços ficam desconectados sem um Correlation ID, e como um único identificador propagado permite rastrear a jornada completa de uma requisição.

## Pré-requisitos

- [.NET 10 SDK](https://dotnet.microsoft.com/download)
- [Docker Desktop](https://www.docker.com/products/docker-desktop)

## Como rodar

```bash
# Na raiz do projeto 5-sinais
docker compose up -d

cd src/Sinal04.CorrelationId
dotnet run
```

A aplicação sobe na porta **5053**.

## Como fazer o demo

### 1. Envie um pedido válido para ambas as filas

```bash
curl -X POST http://localhost:5053/orders/without-correlation \
  -H "Content-Type: application/json" \
  -d '{"customerName": "Maria", "amount": 500.00}'

curl -X POST http://localhost:5053/orders/with-correlation \
  -H "Content-Type: application/json" \
  -d '{"customerName": "Maria", "amount": 500.00}'
```

Observe nos logs:
- `[SEM-CID]` — logs de cada serviço sem identificador comum
- `[COM-CID]` — cada log inclui `cid=xxxxxxxx`, conectando toda a jornada

### 2. Envie um pedido que falha no serviço de notificação

```bash
curl -X POST http://localhost:5053/orders/without-correlation \
  -H "Content-Type: application/json" \
  -d '{"customerName": "Carlos", "amount": 200.00}'

curl -X POST http://localhost:5053/orders/with-correlation \
  -H "Content-Type: application/json" \
  -d '{"customerName": "Carlos", "amount": 200.00}'
```

Observe nos logs:
- `[SEM-CID]` — erro aparece, mas qual request causou? Boa sorte vasculhando logs
- `[COM-CID]` — `grep` pelo `cid` retornado na resposta HTTP e veja a jornada completa até o erro

### 3. Envie vários pedidos rapidamente

```bash
curl -X POST http://localhost:5053/orders/without-correlation \
  -H "Content-Type: application/json" \
  -d '{"customerName": "Ana", "amount": 1500.00}'

curl -X POST http://localhost:5053/orders/with-correlation \
  -H "Content-Type: application/json" \
  -d '{"customerName": "Ana", "amount": 1500.00}'
```

- Pedidos com `amount > 1000` geram um **warning de estoque baixo** no serviço de inventory
- Com correlation ID, o warning fica conectado ao pedido que causou

### 4. Filtre os logs pelo correlation ID

Use o `correlationId` retornado na resposta HTTP para filtrar:

```bash
# No terminal onde a aplicação está rodando, use Ctrl+F ou:
# (Linux/Mac) grep 'CORRELATION_ID' nos logs
```

## Estrutura

| Arquivo | Papel |
|---------|-------|
| `Consumers/NaiveConsumer.cs` | Pipeline sem correlation ID — logs isolados por serviço |
| `Consumers/CorrelationIdConsumer.cs` | Pipeline com correlation ID — logs rastreáveis |
| `Program.cs` | Endpoints HTTP + geração do correlation ID |
| `RabbitMqConnection.cs` | Publicação de mensagens com headers opcionais |

## Como funciona o Correlation ID neste exemplo

```
Request HTTP chega
├── /without-correlation → publica mensagem SEM header
│   └── Consumer processa pipeline → logs SEM identificador comum
│
└── /with-correlation → gera correlation_id, publica COM header x-correlation-id
    └── Consumer extrai header → inclui cid= em TODOS os logs
```

### Pipeline simulado (5 serviços)

```
gateway → orders → payments → inventory → notifications
```

Cada "serviço" gera logs. Sem correlation ID, são linhas soltas. Com correlation ID, um `grep` retorna a jornada completa.

## Propagação do header

```
Client → HTTP POST (gera correlation_id=abc123)
  → RabbitMQ message (header: x-correlation-id=abc123)
    → Consumer extrai header
      → Log: [COM-CID] cid=abc123 [gateway] request received
      → Log: [COM-CID] cid=abc123 [orders] processing order...
      → Log: [COM-CID] cid=abc123 [payments] payment approved
      → Log: [COM-CID] cid=abc123 [inventory] reserving stock
      → Log: [COM-CID] cid=abc123 [notifications] email sent
```
