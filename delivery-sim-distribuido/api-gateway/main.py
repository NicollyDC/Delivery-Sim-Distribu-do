import asyncio
import logging
import os
import time
from typing import Any

import grpc
import numpy as np
import uvicorn
from fastapi import FastAPI
from pydantic import BaseModel, Field

import aggregator_pb2
import aggregator_pb2_grpc
import worker_pb2
import worker_pb2_grpc

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("api-gateway")

SEMENTE = 42
WORKER_TIMEOUT_S = float(os.environ.get("WORKER_TIMEOUT_S", "10"))
AGGREGATOR_TIMEOUT_S = float(os.environ.get("AGGREGATOR_TIMEOUT_S", "5"))
RETRY_BACKOFF_S = 0.5
WORKER_RETRIES = 1
AGGREGATOR_RETRIES = 1
FALLBACK_REPLICAS = 5
FALLBACK_PEDIDOS = 2000

MEDIA_INTERVALO = 5.0
MEDIA_PREPARO = 15.0
DESVIO_PREPARO = 3.0
MEDIA_ENTREGA = 20.0
DESVIO_ENTREGA = 5.0

app = FastAPI(title="Delivery Sim API Gateway")


class SimulacaoRequest(BaseModel):
    entregadores: list[int] = Field(default=[3, 4, 5, 6])
    n_replicas: int = 30
    n_pedidos: int = 20000
    warm_up: int = 200
    limite_min: int = 45


def simular(
    n_entregadores: int,
    n_pedidos: int,
    seed: int,
    warm_up: int = 200,
    limite: int = 45,
) -> tuple[float, float, float, float]:
    rng = np.random.default_rng(seed)
    entregadores_livres = np.zeros(n_entregadores, dtype=np.float64)
    tempos: list[float] = []
    chegada = 0.0

    for i in range(n_pedidos):
        if i > 0:
            chegada += rng.exponential(MEDIA_INTERVALO)

        preparo = max(1.0, rng.normal(MEDIA_PREPARO, DESVIO_PREPARO))
        pronto = chegada + preparo

        idx = int(np.argmin(entregadores_livres))
        inicio = max(pronto, entregadores_livres[idx])
        entrega = max(1.0, rng.normal(MEDIA_ENTREGA, DESVIO_ENTREGA))
        fim = inicio + entrega
        entregadores_livres[idx] = fim

        if i >= warm_up:
            tempos.append(fim - chegada)

    tempos_arr = np.array(tempos, dtype=np.float64)
    media = float(np.mean(tempos_arr))
    desvio = float(np.std(tempos_arr, ddof=1))
    p95 = float(np.percentile(tempos_arr, 95))
    taxa_atraso = float(np.mean(tempos_arr > limite))

    return media, desvio, p95, taxa_atraso


def run_local_worker_fallback(
    n_entregadores: int,
    seed_base: int,
    warm_up: int,
    limite_min: int,
) -> list[worker_pb2.ReplicaMetric]:
    replicas = []
    for i in range(FALLBACK_REPLICAS):
        seed = seed_base + i
        media, desvio, p95, taxa_atraso = simular(
            n_entregadores,
            FALLBACK_PEDIDOS,
            seed,
            warm_up,
            limite_min,
        )
        replicas.append(
            worker_pb2.ReplicaMetric(
                media=media,
                desvio=desvio,
                p95=p95,
                taxa_atraso=taxa_atraso,
                seed=seed,
            )
        )
    return replicas


def compute_stats_fallback(
    n_entregadores: int,
    replicas: list[worker_pb2.ReplicaMetric],
) -> dict[str, Any]:
    medias = [r.media for r in replicas]
    desvios = [r.desvio for r in replicas]
    p95s = [r.p95 for r in replicas]
    taxas = [r.taxa_atraso for r in replicas]

    return {
        "n_entregadores": n_entregadores,
        "media": {"valor": round(float(np.mean(medias)), 4), "margem": 0.0},
        "desvio": {"valor": round(float(np.mean(desvios)), 4), "margem": 0.0},
        "p95": {"valor": round(float(np.mean(p95s)), 4), "margem": 0.0},
        "taxa_atraso": {"valor": round(float(np.mean(taxas)), 4), "margem": 0.0},
        "fallback": True,
        "motivo": "aggregator-stats indisponível, IC não calculado",
    }


def partition_replicas(n_replicas: int, n_workers: int) -> list[tuple[int, int]]:
    base = n_replicas // n_workers
    remainder = n_replicas % n_workers
    partitions: list[tuple[int, int]] = []
    seed = SEMENTE

    for i in range(n_workers):
        count = base + (1 if i < remainder else 0)
        if count > 0:
            partitions.append((count, seed))
            seed += count

    return partitions


def parse_worker_hosts() -> list[str]:
    hosts = os.environ.get(
        "WORKER_HOSTS",
        "worker-simulation-1:50051,worker-simulation-2:50051",
    )
    return [host.strip() for host in hosts.split(",") if host.strip()]


def stats_response_to_dict(response: aggregator_pb2.StatsResponse) -> dict[str, Any]:
    return {
        "n_entregadores": response.n_entregadores,
        "media": {
            "valor": round(response.media.valor, 4),
            "margem": round(response.media.margem, 4),
        },
        "desvio": {
            "valor": round(response.desvio.valor, 4),
            "margem": round(response.desvio.margem, 4),
        },
        "p95": {
            "valor": round(response.p95.valor, 4),
            "margem": round(response.p95.margem, 4),
        },
        "taxa_atraso": {
            "valor": round(response.taxa_atraso.valor, 4),
            "margem": round(response.taxa_atraso.margem, 4),
        },
        "fallback": False,
    }


class GrpcClients:
    def __init__(self) -> None:
        self.worker_channels: dict[str, grpc.aio.Channel] = {}
        self.worker_stubs: dict[str, worker_pb2_grpc.SimulationWorkerStub] = {}
        self.worker_ids: dict[str, str] = {}

        for host in parse_worker_hosts():
            channel = grpc.aio.insecure_channel(host)
            self.worker_channels[host] = channel
            self.worker_stubs[host] = worker_pb2_grpc.SimulationWorkerStub(channel)
            self.worker_ids[host] = host.split(":")[0]

        aggregator_host = os.environ.get("AGGREGATOR_HOST", "aggregator-stats:50052")
        self.aggregator_channel = grpc.aio.insecure_channel(aggregator_host)
        self.aggregator_stub = aggregator_pb2_grpc.AggregatorStatsStub(
            self.aggregator_channel
        )

    async def close(self) -> None:
        for channel in self.worker_channels.values():
            await channel.close()
        await self.aggregator_channel.close()


clients: GrpcClients | None = None


@app.on_event("startup")
async def startup() -> None:
    global clients
    clients = GrpcClients()
    logger.info(
        "Gateway iniciado. Workers=%s timeout_worker=%ss timeout_aggregator=%ss",
        list(clients.worker_stubs.keys()),
        WORKER_TIMEOUT_S,
        AGGREGATOR_TIMEOUT_S,
    )


@app.on_event("shutdown")
async def shutdown() -> None:
    if clients is not None:
        await clients.close()


async def call_worker_once(
    stub: worker_pb2_grpc.SimulationWorkerStub,
    request: worker_pb2.BatchRequest,
    worker_label: str,
) -> worker_pb2.BatchResult:
    return await stub.RunBatch(request, timeout=WORKER_TIMEOUT_S)


async def call_worker_with_resilience(
    primary_host: str,
    request: worker_pb2.BatchRequest,
    all_hosts: list[str],
) -> tuple[list[worker_pb2.ReplicaMetric], bool, str | None, set[str]]:
    assert clients is not None

    used_workers: set[str] = set()
    primary_stub = clients.worker_stubs[primary_host]
    primary_id = clients.worker_ids[primary_host]

    for attempt in range(WORKER_RETRIES + 1):
        try:
            logger.info(
                "Enviando lote para %s (tentativa %s/%s)",
                primary_id,
                attempt + 1,
                WORKER_RETRIES + 1,
            )
            result = await call_worker_once(primary_stub, request, primary_id)
            used_workers.add(result.worker_id or primary_id)
            return list(result.replicas), False, None, used_workers
        except grpc.RpcError as exc:
            logger.warning(
                "Falha no worker %s (tentativa %s): %s",
                primary_id,
                attempt + 1,
                exc,
            )
            if attempt < WORKER_RETRIES:
                await asyncio.sleep(RETRY_BACKOFF_S)

    other_hosts = [host for host in all_hosts if host != primary_host]
    for failover_host in other_hosts:
        failover_stub = clients.worker_stubs[failover_host]
        failover_id = clients.worker_ids[failover_host]
        try:
            logger.warning(
                "Failover: redirecionando lote de %s para %s",
                primary_id,
                failover_id,
            )
            result = await call_worker_once(failover_stub, request, failover_id)
            used_workers.add(result.worker_id or failover_id)
            return list(result.replicas), False, None, used_workers
        except grpc.RpcError as exc:
            logger.warning("Failover para %s falhou: %s", failover_id, exc)

    logger.error(
        "Todos os workers indisponíveis para lote seed_base=%s replicas=%s; "
        "acionando fallback local",
        request.seed_base,
        request.n_replicas,
    )
    loop = asyncio.get_running_loop()
    replicas = await loop.run_in_executor(
        None,
        run_local_worker_fallback,
        request.n_entregadores,
        request.seed_base,
        request.warm_up,
        request.limite_min,
    )
    return (
        replicas,
        True,
        "workers indisponíveis, executado localmente com amostra reduzida",
        used_workers,
    )


async def call_aggregator_with_resilience(
    n_entregadores: int,
    replicas: list[worker_pb2.ReplicaMetric],
) -> dict[str, Any]:
    assert clients is not None

    request = aggregator_pb2.StatsRequest(
        n_entregadores=n_entregadores,
        replicas=replicas,
    )

    for attempt in range(AGGREGATOR_RETRIES + 1):
        try:
            logger.info(
                "Chamando aggregator-stats (tentativa %s/%s)",
                attempt + 1,
                AGGREGATOR_RETRIES + 1,
            )
            response = await clients.aggregator_stub.ComputeStats(
                request,
                timeout=AGGREGATOR_TIMEOUT_S,
            )
            return stats_response_to_dict(response)
        except grpc.RpcError as exc:
            logger.warning(
                "Falha no aggregator (tentativa %s): %s",
                attempt + 1,
                exc,
            )
            if attempt < AGGREGATOR_RETRIES:
                await asyncio.sleep(RETRY_BACKOFF_S)

    logger.error(
        "aggregator-stats indisponível para entregadores=%s; fallback degradado local",
        n_entregadores,
    )
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(
        None,
        compute_stats_fallback,
        n_entregadores,
        replicas,
    )


@app.post("/simulacoes")
async def simulacoes(body: SimulacaoRequest) -> dict[str, Any]:
    assert clients is not None

    start = time.perf_counter()
    worker_hosts = list(clients.worker_stubs.keys())
    partitions = partition_replicas(body.n_replicas, len(worker_hosts))
    resultados: list[dict[str, Any]] = []
    workers_utilizados: set[str] = set()

    for n_entregadores in body.entregadores:
        batch_tasks = []
        batch_hosts: list[str] = []

        for idx, (count, seed_base) in enumerate(partitions):
            host = worker_hosts[idx % len(worker_hosts)]
            batch_hosts.append(host)
            request = worker_pb2.BatchRequest(
                n_entregadores=n_entregadores,
                n_pedidos=body.n_pedidos,
                n_replicas=count,
                seed_base=seed_base,
                warm_up=body.warm_up,
                limite_min=body.limite_min,
            )
            batch_tasks.append(
                call_worker_with_resilience(host, request, worker_hosts)
            )

        batch_results = await asyncio.gather(*batch_tasks)

        all_replicas: list[worker_pb2.ReplicaMetric] = []
        worker_fallback = False
        worker_motivo: str | None = None

        for replicas, fallback, motivo, used in batch_results:
            all_replicas.extend(replicas)
            workers_utilizados.update(used)
            if fallback:
                worker_fallback = True
                worker_motivo = motivo

        stats = await call_aggregator_with_resilience(n_entregadores, all_replicas)

        if worker_fallback:
            stats["fallback"] = True
            stats["motivo"] = worker_motivo

        resultados.append(stats)

    elapsed_ms = int((time.perf_counter() - start) * 1000)
    return {
        "resultados": resultados,
        "meta": {
            "workers_utilizados": sorted(workers_utilizados) or [
                clients.worker_ids[host] for host in worker_hosts
            ],
            "tempo_total_ms": elapsed_ms,
        },
    }


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
