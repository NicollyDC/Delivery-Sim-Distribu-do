# Delivery Sim Distribuído

Sistema distribuído de simulação de delivery em horário de pico, usando Monte Carlo. Reciclagem de um trabalho de Pesquisa Operacional para uma arquitetura de Sistemas Distribuídos com comunicação síncrona via **gRPC** entre múltiplos containers Docker.

> Especificação completa, diagramas e fundamentos de Sistemas Distribuídos em [`especificacao_sistema_distribuido.md`](./especificacao_sistema_distribuido.md). O sistema foi construído por um agente de IA usando **exclusivamente** esse documento como fonte.

## A ideia

Durante o horário de pico, pedidos chegam continuamente, passam por preparo na cozinha e aguardam um entregador disponível. O objetivo é estimar, via Monte Carlo (30 réplicas independentes por cenário, 20.000 pedidos cada):

- Tempo médio de entrega e sua variação (IC 95%)
- Percentual de pedidos entregues com atraso (> 45 min)
- Quantos entregadores são necessários para o sistema operar de forma estável

Como cada réplica é independente, o problema é "embaraçosamente paralelo" — ideal para distribuição de carga entre múltiplos workers.

## Arquitetura

```
Cliente → api-gateway → worker-simulation (×2, gRPC) → api-gateway → aggregator-stats (gRPC) → Resposta
```

| Serviço | Papel | Porta |
|---|---|---|
| `api-gateway` | Recebe `POST /simulacoes`, particiona réplicas entre workers, agrega resultados | `8000` (HTTP) |
| `worker-simulation` (×2) | Executa a simulação Monte Carlo (stateless, escalável horizontalmente) | `50051` (gRPC, interno) |
| `aggregator-stats` | Calcula intervalo de confiança (95%, distribuição t de Student) | `50052` (gRPC, interno) |

## Resiliência

- **Timeout:** 10s (worker) / 5s (aggregator)
- **Retry:** 1 tentativa, backoff de 500ms
- **Failover:** lote redirecionado para outro worker disponível
- **Fallback degradado:**
  - Worker: se todos falharem, o `api-gateway` executa uma amostra reduzida localmente (5 réplicas × 2.000 pedidos)
  - Aggregator: se indisponível, o `api-gateway` calcula estatística simplificada (média/desvio simples, sem IC)
- Cada resultado vem marcado com `"fallback": true/false` e `"motivo"` quando degradado

## Como rodar

```bash
docker compose up --build
```

Isso sobe 4 containers: `api-gateway`, `worker-simulation-1`, `worker-simulation-2` e `aggregator-stats`, todos na rede `delivery-sim-net`.

### Testar

```bash
curl -X POST http://localhost:8000/simulacoes \
  -H "Content-Type: application/json" \
  -d '{"entregadores":[3,4,5,6],"n_replicas":30,"n_pedidos":20000,"warm_up":200,"limite_min":45}'
```

PowerShell:
```powershell
Invoke-RestMethod -Uri http://localhost:8000/simulacoes -Method POST `
  -ContentType "application/json" `
  -Body '{"entregadores":[3,4,5,6],"n_replicas":30,"n_pedidos":20000,"warm_up":200,"limite_min":45}'
```

### Provocar falha (demonstrar resiliência)

```bash
# Failover (1 worker indisponível, sem degradação no resultado)
docker stop delivery-sim-distribuido-worker-simulation-1-1

# Fallback (todos os workers indisponíveis, resultado degradado)
docker stop delivery-sim-distribuido-worker-simulation-1-1 delivery-sim-distribuido-worker-simulation-2-1
```

## Modelo estatístico (parâmetros exatos)

| Parâmetro | Valor | Distribuição |
|---|---|---|
| Intervalo entre pedidos | média 5 min | Exponencial |
| Tempo de preparo | média 15 min, desvio 3 min | Normal truncada |
| Tempo de entrega | média 20 min, desvio 5 min | Normal truncada |
| Warm-up descartado | 200 pedidos | — |
| Limite de atraso | 45 min | — |
| Seed | 42 + índice da réplica | `np.random.default_rng` |

> ⚠️ Nota de teoria de filas: com 3–4 entregadores, a utilização do sistema fica em ou acima de 100% (λ = 0,2 pedidos/min ≈ capacidade total), o que gera atrasos crescentes e não-estáveis nessa faixa — comportamento esperado do modelo, não bug. A partir de 5 entregadores a utilização cai para ~80% e os resultados se estabilizam.

## Fundamentos de Sistemas Distribuídos demonstrados

Particionamento de carga, escalabilidade horizontal (workers stateless), comunicação síncrona via RPC (gRPC), balanceamento round-robin, idempotência (seeds determinísticas), consistência forte na agregação, trade-off CAP (consistência > disponibilidade total), tolerância a falhas (timeout/retry/failover/fallback em duas camadas).

## Stack

- Python 3.11, FastAPI, gRPC (`grpcio`, `grpcio-tools`), NumPy, SciPy
- Docker Compose

## Estrutura

```
delivery-sim-distribuido/
├── docker-compose.yml
├── proto/
│   ├── worker.proto
│   └── aggregator.proto
├── api-gateway/
├── worker-simulation/
└── aggregator-stats/
```
