"""De la API al tablero, con datos inventados."""

import json
import os
import shutil
import subprocess

import boto3
import dagster as dg
import duckdb
import pytest
from api_falsa import ApiFalsa, contrato
from moto.server import ThreadedMotoServer

from secop import config
from secop.almacen import Almacen
from secop.fuentes import CONTRATOS, REFERENCIAS
from secop.ingesta import ingerir_mensual, ingerir_referencia
from secop.tablero import exportar


def api_de_prueba() -> ApiFalsa:
    return ApiFalsa(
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


def ejecutar(api: ApiFalsa, datos, bronce: str, **entorno) -> None:
    almacen = Almacen(bronce)
    with api.cliente() as cliente:
        ingerir_mensual(cliente, almacen, CONTRATOS, "2026-01")
        for fuente in REFERENCIAS:
            ingerir_referencia(cliente, almacen, fuente)
    rutas = {"SECOP_DATA_DIR": datos.as_posix(), "SECOP_BRONCE": bronce, "PYTHONUTF8": "1"}
    resultado = subprocess.run(
        [shutil.which("dbt"), "build", "--target-path", str(datos / "target")],
        cwd=config.DIR_DBT,
        env=os.environ | rutas | entorno,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    assert resultado.returncode == 0, resultado.stdout[-4000:] + resultado.stderr[-2000:]


def consultar(datos, sql: str) -> list[tuple]:
    with duckdb.connect(str(datos / "secop.duckdb"), read_only=True) as con:
        return con.execute(sql).fetchall()


@pytest.fixture(scope="module")
def datos(tmp_path_factory):
    carpeta = tmp_path_factory.mktemp("datos")
    ejecutar(api_de_prueba(), carpeta, (carpeta / "bronce").as_posix())
    return carpeta


def test_el_valor_no_creible_va_a_cuarentena(datos):
    assert consultar(datos, "select id_contrato from oro.contratos_en_cuarentena") == [("ERROR",)]
    assert consultar(datos, "select sum(valor_cop) from oro.fct_contratos") == [(16_000_000,)]


def test_convierte_a_dolares_con_la_trm(datos):
    sql = "select valor_usd from oro.fct_contratos where id_contrato = 'A'"
    assert consultar(datos, sql) == [(1000,)]


def test_cruza_departamentos_con_el_dane(datos):
    sql = "select id_contrato, codigo_departamento from oro.fct_contratos"
    assert dict(consultar(datos, sql)) == {"A": "05", "B": "11", "C": None, "EMPRESA": "05"}


def test_exporta_el_tablero(datos, tmp_path):
    exportar(datos / "secop.duckdb", tmp_path / "datos.js")
    texto = (tmp_path / "datos.js").read_text(encoding="utf-8")
    contenido = json.loads(texto.removeprefix("window.DATOS = ").removesuffix(";\n"))
    assert contenido["calidad"]["en_cuarentena"] == 1
    assert sum(f["contratos"] for f in contenido["mensual"]) == 4


def test_la_segunda_ejecucion_solo_rehace_el_mes_que_cambio(tmp_path):
    api, bronce = api_de_prueba(), (tmp_path / "bronce").as_posix()
    ejecutar(api, tmp_path, bronce)
    # Si enero se volviera a procesar, esta marca puesta a mano desaparecería.
    with duckdb.connect(str(tmp_path / "secop.duckdb")) as con:
        con.execute("update oro.fct_contratos set tipo_contrato = 'marca' where mes = '2026-01'")

    api.version = 2
    api.contratos = [c for c in api.contratos if c["id_contrato"] != "C"]  # Retirado de la fuente.
    api.contratos.append(contrato("NUEVO", "2026-02-20"))
    api.contratos[-2]["valor_del_contrato"] = "5000000"  # Corrigen el valor de ERROR.
    ejecutar(api, tmp_path, bronce)

    sql = "select id_contrato, tipo_contrato = 'marca' from oro.fct_contratos"
    assert dict(consultar(tmp_path, sql)) == {
        "A": True,
        "B": True,
        "EMPRESA": False,
        "ERROR": False,
        "NUEVO": False,
    }
    assert consultar(tmp_path, "select * from oro.contratos_en_cuarentena") == []


@pytest.mark.nube
def test_funciona_igual_con_bronce_en_un_bucket(datos, tmp_path, monkeypatch):
    servidor = ThreadedMotoServer(port=0)
    servidor.start()
    puerto = servidor.get_host_and_port()[1]
    entorno = {
        "AWS_ENDPOINT_URL": f"http://127.0.0.1:{puerto}",
        "AWS_ACCESS_KEY_ID": "prueba",
        "AWS_SECRET_ACCESS_KEY": "prueba",
        "AWS_DEFAULT_REGION": "us-east-1",
    }
    for nombre, valor in entorno.items():
        monkeypatch.setenv(nombre, valor)
    try:
        boto3.client("s3").create_bucket(Bucket="secop")
        ejecutar(api_de_prueba(), tmp_path, "s3://secop/bronce")
    finally:
        servidor.stop()
    sql = "select * exclude (extraido_en) from oro.fct_contratos order by id_contrato"
    assert consultar(tmp_path, sql) == consultar(datos, sql)
    assert not (tmp_path / "bronce").exists()


def test_el_tablero_espera_a_dbt_en_dagster():
    from secop.definiciones import defs

    grafo = defs.resolve_asset_graph()
    padres = grafo.get(dg.AssetKey("datos_tablero")).parent_keys
    assert len(padres) == 4
    assert all(grafo.get(padre).is_materializable for padre in padres)
    assert grafo.get(dg.AssetKey(["plata", "stg_contratos"])).parent_keys == {
        dg.AssetKey(["bronce", "contratos"])
    }
