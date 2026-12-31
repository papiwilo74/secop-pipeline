"""Capa de bronce: copia fiel de la fuente en Parquet, un archivo por mes de firma.

La fuente no ofrece una marca de agua por fila: republica la tabla completa (`:updated_at` es igual
en todas las filas) y `ultima_actualizacion` está vacía en un tercio de los contratos. Por eso los
cambios se detectan en dos niveles:

1. La fecha de publicación del dataset. Si no cambió, no hay nada que hacer.
2. Una huella por mes (conteo, sumas y última fecha). Solo se descargan los meses que difieren.
"""

import json
import logging
import os
import shutil
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date
from pathlib import Path

import duckdb

from secop import config
from secop.socrata import Socrata

log = logging.getLogger(__name__)

SELECCION = ",".join([*config.COLUMNAS_CONTRATOS, config.NOMBRE_PROVEEDOR])


class DescargaIncompleta(RuntimeError):
    """Lo descargado no coincide con lo que la fuente dice tener."""


def _mes_siguiente(mes: str) -> str:
    anio, numero = map(int, mes.split("-"))
    return f"{anio + numero // 12}-{numero % 12 + 1:02d}"


def _escribir_json(ruta: Path, contenido) -> None:
    ruta.parent.mkdir(parents=True, exist_ok=True)
    temporal = ruta.with_suffix(".tmp")
    temporal.write_text(json.dumps(contenido, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(temporal, ruta)


def _csv_a_parquet(archivos: list[Path], destino: Path) -> int:
    """Convierte CSV a Parquet sin interpretar tipos (eso le toca a dbt). Devuelve las filas."""
    destino.parent.mkdir(parents=True, exist_ok=True)
    temporal = destino.with_suffix(".tmp")
    with duckdb.connect() as con:
        con.execute(
            f"""
            copy (
                select *, current_timestamp::timestamp as _extraido_en
                from read_csv({[a.as_posix() for a in archivos]},
                              all_varchar = true, header = true, quote = '"', escape = '"')
            ) to '{temporal.as_posix()}' (format parquet, compression zstd)
            """
        )
        filas = con.execute(
            "select count(*) from read_parquet(?)", [temporal.as_posix()]
        ).fetchone()[0]
    if filas == 0:
        temporal.unlink()
        raise DescargaIncompleta(f"{destino.stem}: la fuente respondió sin filas")
    os.replace(temporal, destino)  # Atómico: nunca queda un archivo a medio escribir.
    return filas


def huellas_de_la_fuente(api: Socrata, mes_inicial: str) -> dict[str, dict]:
    """Resumen de cada mes de firma. Si cambia, el mes cambió."""
    filas = api.json(
        config.DATASET_CONTRATOS,
        select=(
            "date_trunc_ym(fecha_de_firma) as mes, count(*) as filas, "
            "max(ultima_actualizacion) as ultima_actualizacion, "
            "sum(valor_del_contrato) as valor, sum(valor_pagado) as pagado"
        ),
        where=f"fecha_de_firma >= '{mes_inicial}-01'",
        group="mes",
        order="mes",
        limit=1000,
    )
    return {
        f["mes"][:7]: {
            "filas": int(f["filas"]),
            "ultima_actualizacion": f.get("ultima_actualizacion"),
            "valor": f.get("valor"),
            "pagado": f.get("pagado"),
        }
        for f in filas
    }


def _descargar_mes(api: Socrata, mes: str, filas_esperadas: int, dir_bronce: Path) -> None:
    where = (
        f"fecha_de_firma >= '{mes}-01T00:00:00' "
        f"and fecha_de_firma < '{_mes_siguiente(mes)}-01T00:00:00'"
    )
    carpeta = Path(tempfile.mkdtemp(prefix=f"secop-{mes}-"))

    def pagina(desde: int) -> Path:
        ruta = carpeta / f"{desde:09d}.csv"
        ruta.write_bytes(
            api.csv(
                config.DATASET_CONTRATOS,
                select=SELECCION,
                where=where,
                order=":id",  # Sin un orden estable, las páginas se solapan y se pierden filas.
                limit=config.FILAS_POR_PAGINA,
                offset=desde,
            )
        )
        return ruta

    try:
        with ThreadPoolExecutor(config.CONEXIONES) as grupo:
            paginas = list(grupo.map(pagina, range(0, filas_esperadas, config.FILAS_POR_PAGINA)))
        nuevo = carpeta / "mes.parquet"
        _csv_a_parquet(paginas, nuevo)
        with duckdb.connect() as con:
            filas, unicos = con.execute(
                "select count(*), count(distinct id_contrato) from read_parquet(?)", [str(nuevo)]
            ).fetchone()
        if not filas == unicos == filas_esperadas:
            raise DescargaIncompleta(
                f"{mes}: se esperaban {filas_esperadas} contratos y llegaron "
                f"{filas} filas ({unicos} únicas)"
            )
        destino = dir_bronce / "contratos" / f"mes={mes}" / "contratos.parquet"
        destino.parent.mkdir(parents=True, exist_ok=True)
        temporal = destino.with_suffix(".tmp")
        shutil.move(nuevo, temporal)
        os.replace(temporal, destino)
    finally:
        shutil.rmtree(carpeta, ignore_errors=True)


def _resumen(huellas: dict[str, dict], descargados: list[str]) -> dict:
    return {
        "meses_en_fuente": len(huellas),
        "meses_descargados": len(descargados),
        "filas_descargadas": sum(huellas[mes]["filas"] for mes in descargados),
        "filas_en_fuente": sum(h["filas"] for h in huellas.values()),
    }


def ingerir_contratos(
    api: Socrata,
    dir_bronce: Path = config.DIR_BRONCE,
    mes_inicial: str = config.MES_INICIAL,
    completa: bool = False,
) -> dict:
    """Descarga solo los meses nuevos o modificados. Repetirla sin cambios no hace nada."""
    ruta_manifiesto = dir_bronce / "contratos" / "_manifiesto.json"
    # Con otro mes inicial u otras columnas, lo ya descargado no es comparable: se empieza de cero.
    manifiesto = {"mes_inicial": mes_inicial, "seleccion": SELECCION, "version": None, "meses": {}}
    if ruta_manifiesto.exists() and not completa:
        previo = json.loads(ruta_manifiesto.read_text(encoding="utf-8"))
        if (previo["mes_inicial"], previo["seleccion"]) == (mes_inicial, SELECCION):
            manifiesto = previo

    version = api.version(config.DATASET_CONTRATOS)
    if manifiesto["version"] == version:
        log.info("La fuente no se ha vuelto a publicar; nada que descargar")
        return _resumen(manifiesto["meses"], [])

    huellas = huellas_de_la_fuente(api, mes_inicial)
    if not huellas:
        raise DescargaIncompleta("La fuente no devolvió ningún mes; no se toca lo ya cargado")

    pendientes = [mes for mes, huella in huellas.items() if manifiesto["meses"].get(mes) != huella]
    log.info("Meses en la fuente: %d; por descargar: %d", len(huellas), len(pendientes))
    with ThreadPoolExecutor(config.CONEXIONES) as grupo:
        tareas = {
            grupo.submit(_descargar_mes, api, mes, huellas[mes]["filas"], dir_bronce): mes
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
            _escribir_json(ruta_manifiesto, manifiesto)
            log.info("%s: %d contratos", mes, huellas[mes]["filas"])

    # La versión se anota al final: solo cuenta como vista si todos sus meses quedaron cargados.
    manifiesto["version"] = version
    _escribir_json(ruta_manifiesto, manifiesto)
    return _resumen(huellas, pendientes)


def ingerir_referencia(
    api: Socrata, nombre: str, dataset: str, dir_bronce: Path = config.DIR_BRONCE, **consulta
) -> int:
    """Tablas pequeñas (TRM, DIVIPOLA): se reemplazan completas en cada ejecución."""
    with tempfile.TemporaryDirectory(prefix=f"secop-{nombre}-") as carpeta:
        ruta = Path(carpeta) / f"{nombre}.csv"
        ruta.write_bytes(api.csv(dataset, limit=config.FILAS_POR_PAGINA, **consulta))
        return _csv_a_parquet([ruta], dir_bronce / nombre / f"{nombre}.parquet")


def ingerir_trm(api: Socrata, dir_bronce: Path = config.DIR_BRONCE) -> int:
    # Un mes de margen: la TRM del 1 de enero pudo fijarse en diciembre.
    anio = date.fromisoformat(f"{config.MES_INICIAL}-01").year - 1
    return ingerir_referencia(
        api,
        "trm",
        config.DATASET_TRM,
        dir_bronce,
        select="valor,vigenciadesde,vigenciahasta",
        where=f"vigenciadesde >= '{anio}-12-01'",
        order="vigenciadesde",
    )


def ingerir_divipola(api: Socrata, dir_bronce: Path = config.DIR_BRONCE) -> int:
    return ingerir_referencia(api, "divipola", config.DATASET_DIVIPOLA, dir_bronce)
