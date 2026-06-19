import logging
import os
from concurrent import futures

import grpc
import numpy as np

import worker_pb2
import worker_pb2_grpc

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("worker-simulation")

MEDIA_INTERVALO = 5.0
MEDIA_PREPARO = 15.0
DESVIO_PREPARO = 3.0
MEDIA_ENTREGA = 20.0
DESVIO_ENTREGA = 5.0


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


class SimulationWorkerServicer(worker_pb2_grpc.SimulationWorkerServicer):
    def __init__(self, worker_id: str) -> None:
        self.worker_id = worker_id

    def RunBatch(self, request, context):
        logger.info(
            "RunBatch recebido: entregadores=%s pedidos=%s replicas=%s seed_base=%s",
            request.n_entregadores,
            request.n_pedidos,
            request.n_replicas,
            request.seed_base,
        )

        replicas = []
        for i in range(request.n_replicas):
            seed = request.seed_base + i
            media, desvio, p95, taxa_atraso = simular(
                request.n_entregadores,
                request.n_pedidos,
                seed,
                request.warm_up,
                request.limite_min,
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

        logger.info(
            "RunBatch concluído em %s: %s réplicas processadas",
            self.worker_id,
            len(replicas),
        )
        return worker_pb2.BatchResult(replicas=replicas, worker_id=self.worker_id)


def serve() -> None:
    worker_id = os.environ.get("WORKER_ID", "worker-simulation")
    port = os.environ.get("GRPC_PORT", "50051")
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    worker_pb2_grpc.add_SimulationWorkerServicer_to_server(
        SimulationWorkerServicer(worker_id),
        server,
    )
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    logger.info("worker-simulation (%s) escutando na porta %s", worker_id, port)
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
