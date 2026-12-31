"""Exporta la capa de oro a un archivo que el tablero estático carga sin servidor."""

import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb

from secop import config


def _a_json(valor):
    if isinstance(valor, Decimal):
        return round(float(valor))
    if isinstance(valor, date | datetime):
        return valor.isoformat()
    raise TypeError(f"Tipo no previsto en el tablero: {type(valor)}")


def exportar(
    ruta_duckdb: Path = config.RUTA_DUCKDB, destino: Path = config.DIR_TABLERO / "datos.js"
) -> dict:
    with duckdb.connect(str(ruta_duckdb), read_only=True) as con:

        def consultar(sql: str) -> list[dict]:
            cursor = con.execute(sql)
            columnas = [c[0] for c in cursor.description]
            return [dict(zip(columnas, fila, strict=True)) for fila in cursor.fetchall()]

        datos = {
            "calidad": consultar("select * from oro.resumen_calidad")[0],
            "mensual": consultar("select * from oro.agg_mensual order by all"),
            "entidades": consultar(
                "select * from oro.agg_entidades order by anio, departamento, valor_cop desc"
            ),
            "cuarentena": consultar(
                "select * from oro.contratos_en_cuarentena "
                "order by valor_cop desc nulls last limit 10"
            ),
        }
    destino.parent.mkdir(parents=True, exist_ok=True)
    # Un .js en vez de .json: así el tablero abre también con doble clic, sin servidor.
    texto = json.dumps(datos, default=_a_json, ensure_ascii=False, separators=(",", ":"))
    destino.write_text(f"window.DATOS = {texto};\n", encoding="utf-8")
    return {"filas_mensuales": len(datos["mensual"]), "kilobytes": destino.stat().st_size // 1024}
