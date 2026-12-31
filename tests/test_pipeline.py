"""De la API al tablero, con datos inventados y sin internet."""

import json
import os
import shutil
import subprocess

import dagster as dg
import duckdb
import pytest
from api_falsa import ApiFalsa, contrato

from secop import config
from secop.ingesta import ingerir_contratos, ingerir_divipola, ingerir_trm
from secop.tablero import exportar


@pytest.fixture(scope="module")
def almacen(tmp_path_factory):
    datos = tmp_path_factory.mktemp("datos")
    api = ApiFalsa(
        [
            contrato("A", "2026-01-15"),
            contrato("B", "2026-01-20", departamento="Distrito Capital de Bogotá"),
            contrato("C", "2026-02-10", departamento="No Definido"),
            contrato(
                "EMPRESA",
                "2026-02-11",
                codigo_proveedor="2",
                tipodocproveedor="NIT",
                nombre_proveedor="ACME SAS",
            ),
            contrato("ERROR", "2026-02-12", valor_del_contrato="577152576000000"),
        ]
    )
    with api.cliente() as cliente:
        ingerir_contratos(cliente, datos / "bronce", "2026-01")
        ingerir_trm(cliente, datos / "bronce")
        ingerir_divipola(cliente, datos / "bronce")
    resultado = subprocess.run(
        [shutil.which("dbt"), "build", "--target-path", str(datos / "target")],
        cwd=config.DIR_DBT,
        env=os.environ | {"SECOP_DATA_DIR": datos.as_posix(), "PYTHONUTF8": "1"},
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    assert resultado.returncode == 0, resultado.stdout[-4000:] + resultado.stderr[-2000:]
    return datos / "secop.duckdb"


def consultar(ruta, sql):
    with duckdb.connect(str(ruta), read_only=True) as con:
        return con.execute(sql).fetchall()


def test_el_valor_no_creible_va_a_cuarentena(almacen):
    assert consultar(almacen, "select id_contrato from oro.contratos_en_cuarentena") == [("ERROR",)]
    assert consultar(almacen, "select sum(valor_cop) from oro.fct_contratos")[0][0] == 16_000_000


def test_convierte_a_dolares_con_la_trm(almacen):
    sql = "select valor_usd from oro.fct_contratos where id_contrato = 'A'"
    assert consultar(almacen, sql)[0][0] == 1000


def test_cruza_departamentos_con_el_dane(almacen):
    sql = "select id_contrato, codigo_departamento from oro.fct_contratos order by 1"
    assert dict(consultar(almacen, sql)) == {"A": "05", "B": "11", "C": None, "EMPRESA": "05"}


def test_exporta_el_tablero(almacen, tmp_path):
    exportar(almacen, tmp_path / "datos.js")
    texto = (tmp_path / "datos.js").read_text(encoding="utf-8")
    datos = json.loads(texto.removeprefix("window.DATOS = ").removesuffix(";\n"))
    assert datos["calidad"]["en_cuarentena"] == 1
    assert sum(f["contratos"] for f in datos["mensual"]) == 4


def test_el_tablero_espera_a_dbt_en_dagster():
    from secop.definiciones import defs

    grafo = defs.resolve_asset_graph()
    padres = grafo.get(dg.AssetKey("datos_tablero")).parent_keys
    assert len(padres) == 4
    assert all(grafo.get(padre).is_materializable for padre in padres)
