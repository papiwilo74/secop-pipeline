"""Capa de bronce: copia fiel de la fuente en Parquet.

SECOP no ofrece una marca de agua por fila: republica la tabla completa (`:updated_at` es igual en
todas las filas) y `ultima_actualizacion` está vacía en un tercio de los contratos. Por eso los
cambios se detectan en dos niveles:

1. La fecha de publicación del dataset. Si no cambió, no hay nada que hacer.
2. Una huella por mes (conteo, sumas y última fecha). Solo se descargan los meses que difieren.
"""

import logging
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import duckdb

from secop import config
from secop.almacen import Almacen
from secop.fuentes import FuenteMensual, FuenteReferencia
from secop.socrata import Socrata

log = logging.getLogger(__name__)


class DescargaIncompleta(RuntimeError):
    """Lo descargado no coincide con lo que la fuente dice tener."""


def _mes_siguiente(mes: str) -> str:
    anio, numero = map(int, mes.split("-"))
    return f"{anio + numero // 12}-{numero % 12 + 1:02d}"


def _csv_a_parquet(archivos: list[Path], destino: Path, clave: str | None = None) -> tuple:
    """Convierte sin interpretar tipos (eso le toca a dbt). Devuelve filas y claves únicas."""
    with duckdb.connect() as con:
        con.execute(
            f"""
            copy (
                select *, current_timestamp::timestamp as _extraido_en
                from read_csv({[a.as_posix() for a in archivos]},
                              all_varchar = true, header = true, quote = '"', escape = '"')
            ) to '{destino.as_posix()}' (format parquet, compression zstd)
            """
        )
        unicas = f"count(distinct {clave})" if clave else "count(*)"
        return con.execute(
            f"select count(*), {unicas} from read_parquet(?)", [destino.as_posix()]
        ).fetchone()


def _huellas(api: Socrata, fuente: FuenteMensual, mes_inicial: str) -> dict[str, dict]:
    """Resumen de cada mes en la fuente. Si cambia, el mes cambió."""
    agregados = ", ".join(f"{sql} as {alias}" for alias, sql in fuente.huella.items())
    filas = api.json(
        fuente.dataset,
        select=f"date_trunc_ym({fuente.fecha}) as mes, count(*) as filas, {agregados}",
        where=f"{fuente.fecha} >= '{mes_inicial}-01'",
        group="mes",
        order="mes",
        limit=1000,
    )
    return {
        f["mes"][:7]: {"filas": int(f["filas"]), **{alias: f.get(alias) for alias in fuente.huella}}
        for f in filas
    }


def _descargar_mes(
    api: Socrata, almacen: Almacen, fuente: FuenteMensual, mes: str, esperadas: int
) -> None:
    where = (
        f"{fuente.fecha} >= '{mes}-01T00:00:00' "
        f"and {fuente.fecha} < '{_mes_siguiente(mes)}-01T00:00:00'"
    )
    with tempfile.TemporaryDirectory(prefix=f"secop-{fuente.nombre}-{mes}-") as temporal:
        carpeta = Path(temporal)

        def pagina(desde: int) -> Path:
            ruta = carpeta / f"{desde:09d}.csv"
            ruta.write_bytes(
                api.csv(
                    fuente.dataset,
                    select=fuente.seleccion,
                    where=where,
                    order=":id",  # Sin un orden estable, las páginas se solapan y se pierden filas.
                    limit=config.FILAS_POR_PAGINA,
                    offset=desde,
                )
            )
            return ruta

        with ThreadPoolExecutor(config.CONEXIONES) as grupo:
            paginas = list(grupo.map(pagina, range(0, esperadas, config.FILAS_POR_PAGINA)))
        parquet = carpeta / "mes.parquet"
        filas, unicas = _csv_a_parquet(paginas, parquet, fuente.clave)
        if not filas == unicas == esperadas:
            raise DescargaIncompleta(
                f"{fuente.nombre} {mes}: se esperaban {esperadas} y llegaron "
                f"{filas} filas ({unicas} únicas)"
            )
        almacen.subir(parquet, f"{fuente.nombre}/mes={mes}/{fuente.nombre}.parquet")


def _resumen(huellas: dict[str, dict], descargados: list[str]) -> dict:
    return {
        "meses_en_fuente": len(huellas),
        "meses_descargados": len(descargados),
        "filas_descargadas": sum(huellas[mes]["filas"] for mes in descargados),
        "filas_en_fuente": sum(h["filas"] for h in huellas.values()),
    }


def ingerir_mensual(
    api: Socrata,
    almacen: Almacen,
    fuente: FuenteMensual,
    mes_inicial: str = config.MES_INICIAL,
    completa: bool = False,
) -> dict:
    """Descarga solo los meses nuevos o modificados. Repetirla sin cambios no hace nada."""
    ruta_manifiesto = f"{fuente.nombre}/_manifiesto.json"
    # Con otro mes inicial u otras columnas, lo ya descargado no es comparable: se empieza de cero.
    manifiesto = {
        "mes_inicial": mes_inicial,
        "seleccion": fuente.seleccion,
        "version": None,
        "meses": {},
    }
    previo = None if completa else almacen.leer_json(ruta_manifiesto)
    if previo and all(previo[k] == manifiesto[k] for k in ("mes_inicial", "seleccion")):
        manifiesto = previo

    version = api.version(fuente.dataset)
    if manifiesto["version"] == version:
        log.info("%s: la fuente no se ha vuelto a publicar", fuente.nombre)
        return _resumen(manifiesto["meses"], [])

    huellas = _huellas(api, fuente, mes_inicial)
    if not huellas:
        raise DescargaIncompleta(f"{fuente.nombre}: la fuente no devolvió ningún mes")

    pendientes = [mes for mes, huella in huellas.items() if manifiesto["meses"].get(mes) != huella]
    log.info("%s: %d meses, %d por descargar", fuente.nombre, len(huellas), len(pendientes))
    with ThreadPoolExecutor(config.CONEXIONES) as grupo:
        tareas = {
            grupo.submit(_descargar_mes, api, almacen, fuente, mes, huellas[mes]["filas"]): mes
            for mes in pendientes
        }
        for tarea in as_completed(tareas):
            mes = tareas[tarea]
            try:
                tarea.result()
            except Exception:
                grupo.shutdown(wait=False, cancel_futures=True)
                raise
            # Se guarda tras cada mes: si otro falla, la siguiente ejecución retoma desde aquí.
            manifiesto["meses"][mes] = huellas[mes]
            almacen.escribir_json(manifiesto, ruta_manifiesto)
            log.info("%s %s: %d filas", fuente.nombre, mes, huellas[mes]["filas"])

    # La versión se anota al final: solo cuenta como vista si todos sus meses quedaron cargados.
    manifiesto["version"] = version
    almacen.escribir_json(manifiesto, ruta_manifiesto)
    return _resumen(huellas, pendientes)


def ingerir_referencia(api: Socrata, almacen: Almacen, fuente: FuenteReferencia) -> int:
    with tempfile.TemporaryDirectory(prefix=f"secop-{fuente.nombre}-") as temporal:
        csv, parquet = Path(temporal) / "tabla.csv", Path(temporal) / "tabla.parquet"
        csv.write_bytes(api.csv(fuente.dataset, limit=config.FILAS_POR_PAGINA, **fuente.consulta))
        filas, _ = _csv_a_parquet([csv], parquet)
        if filas == 0:
            raise DescargaIncompleta(f"{fuente.nombre}: la fuente respondió sin filas")
        if filas == config.FILAS_POR_PAGINA:
            raise DescargaIncompleta(f"{fuente.nombre}: no cabe en una página; use FuenteMensual")
        almacen.subir(parquet, f"{fuente.nombre}/{fuente.nombre}.parquet")
    return filas
