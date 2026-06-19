import logging
from concurrent import futures

import grpc
import numpy as np
from scipy import stats

import aggregator_pb2
import aggregator_pb2_grpc
import worker_pb2

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("aggregator-stats")

CONFIANCA = 0.95


def intervalo_confianca(amostra: list[float]) -> tuple[float, float]:
    arr = np.array(amostra, dtype=np.float64)
    n = len(arr)
    if n == 0:
        return 0.0, 0.0
    if n == 1:
        return float(arr[0]), 0.0

    media = float(np.mean(arr))
    desvio = float(np.std(arr, ddof=1))
    t_crit = stats.t.ppf((1 + CONFIANCA) / 2, n - 1)
    margem = float(t_crit * desvio / np.sqrt(n))
    return media, margem


class AggregatorStatsServicer(aggregator_pb2_grpc.AggregatorStatsServicer):
    def ComputeStats(self, request, context):
        logger.info(
            "ComputeStats recebido: entregadores=%s replicas=%s",
            request.n_entregadores,
            len(request.replicas),
        )

        medias = [r.media for r in request.replicas]
        desvios = [r.desvio for r in request.replicas]
        p95s = [r.p95 for r in request.replicas]
        taxas = [r.taxa_atraso for r in request.replicas]

        media_valor, media_margem = intervalo_confianca(medias)
        desvio_valor, desvio_margem = intervalo_confianca(desvios)
        p95_valor, p95_margem = intervalo_confianca(p95s)
        taxa_valor, taxa_margem = intervalo_confianca(taxas)

        response = aggregator_pb2.StatsResponse(
            n_entregadores=request.n_entregadores,
            media=aggregator_pb2.ConfidenceInterval(
                valor=media_valor,
                margem=media_margem,
            ),
            desvio=aggregator_pb2.ConfidenceInterval(
                valor=desvio_valor,
                margem=desvio_margem,
            ),
            p95=aggregator_pb2.ConfidenceInterval(
                valor=p95_valor,
                margem=p95_margem,
            ),
            taxa_atraso=aggregator_pb2.ConfidenceInterval(
                valor=taxa_valor,
                margem=taxa_margem,
            ),
        )
        logger.info("ComputeStats concluído para %s entregadores", request.n_entregadores)
        return response


def serve() -> None:
    port = "50052"
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    aggregator_pb2_grpc.add_AggregatorStatsServicer_to_server(
        AggregatorStatsServicer(),
        server,
    )
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    logger.info("aggregator-stats escutando na porta %s", port)
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
