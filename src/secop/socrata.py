"""Cliente mínimo para la API Socrata de datos.gov.co."""

import httpx
from tenacity import retry, retry_if_exception, stop_after_attempt, wait_exponential_jitter

from secop import config


def _es_transitorio(error: BaseException) -> bool:
    """Se reintenta por red, límite de peticiones o fallo del servidor; nunca por un 4xx nuestro."""
    if isinstance(error, httpx.HTTPStatusError):
        return error.response.status_code == 429 or error.response.status_code >= 500
    return isinstance(error, httpx.TransportError)


class Socrata:
    def __init__(self, transporte: httpx.BaseTransport | None = None):
        self._http = httpx.Client(
            base_url=config.API,
            # Las consultas agregadas del portal pueden tardar minutos cuando no están en su caché.
            timeout=httpx.Timeout(300, connect=20, pool=None),
            limits=httpx.Limits(max_connections=config.CONEXIONES),
            transport=transporte,
        )

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self._http.close()

    @retry(
        retry=retry_if_exception(_es_transitorio),
        stop=stop_after_attempt(4),
        wait=wait_exponential_jitter(initial=1, max=30),
        reraise=True,
    )
    def _pedir(self, ruta: str, consulta: dict) -> httpx.Response:
        respuesta = self._http.get(ruta, params={f"${k}": v for k, v in consulta.items()})
        respuesta.raise_for_status()
        return respuesta

    def version(self, dataset: str) -> int:
        """Momento de la última publicación. Cambia cada vez que la fuente recarga la tabla."""
        return self._pedir(f"/api/views/{dataset}.json", {}).json()["rowsUpdatedAt"]

    def json(self, dataset: str, **consulta) -> list[dict]:
        return self._pedir(f"/resource/{dataset}.json", consulta).json()

    def csv(self, dataset: str, **consulta) -> bytes:
        return self._pedir(f"/resource/{dataset}.csv", consulta).content
