from dataclasses import replace

import duckdb
import pytest
from api_falsa import ApiFalsa, contrato

from secop import config
from secop.almacen import Almacen
from secop.fuentes import CONTRATOS, MENSUALES
from secop.ingesta import DescargaIncompleta, ingerir_mensual


@pytest.fixture(autouse=True)
def paginas_pequenas_y_sin_esperas(monkeypatch):
    monkeypatch.setattr(config, "FILAS_POR_PAGINA", 2)
    monkeypatch.setattr("tenacity.nap.time.sleep", lambda _: None)


@pytest.fixture
def api():
    enero = [contrato(f"E{i}", "2026-01-15") for i in range(5)]
    return ApiFalsa([*enero, contrato("F1", "2026-02-10")])


def ingerir(api, carpeta, fuente=CONTRATOS, **opciones):
    with api.cliente() as cliente:
        return ingerir_mensual(cliente, Almacen(carpeta), fuente, "2026-01", **opciones)


def contar(carpeta) -> int:
    patron = (carpeta / "contratos/*/*.parquet").as_posix()
    return duckdb.sql(f"from '{patron}'").aggregate("count(*)").fetchall()[0][0]


def test_descarga_todas_las_paginas(api, tmp_path):
    resumen = ingerir(api, tmp_path)
    assert resumen["meses_descargados"] == 2
    assert contar(tmp_path) == 6


def test_si_la_fuente_no_se_republico_ni_siquiera_pide_huellas(api, tmp_path):
    primera = ingerir(api, tmp_path)
    segunda = ingerir(api, tmp_path)
    assert api.consultas_de_huellas == 1
    assert segunda["meses_descargados"] == 0
    assert segunda["filas_en_fuente"] == primera["filas_en_fuente"]


def test_una_republicacion_sin_cambios_no_descarga_nada(api, tmp_path):
    ingerir(api, tmp_path)
    api.meses_pedidos.clear()
    api.version = 2
    assert ingerir(api, tmp_path)["meses_descargados"] == 0
    assert api.meses_pedidos == []


def test_un_pago_nuevo_solo_actualiza_su_mes(api, tmp_path):
    ingerir(api, tmp_path)
    api.meses_pedidos.clear()
    api.version = 2
    api.contratos[-1]["valor_pagado"] = "1000"
    ingerir(api, tmp_path)
    assert set(api.meses_pedidos) == {"2026-02"}
    assert contar(tmp_path) == 6  # Se reemplaza el mes; no se duplican filas.


def test_si_cambian_las_columnas_se_descarga_todo_de_nuevo(api, tmp_path):
    ingerir(api, tmp_path)
    otra = replace(CONTRATOS, columnas=("id_contrato", "fecha_de_firma"))
    assert ingerir(api, tmp_path, fuente=otra)["meses_descargados"] == 2


def test_agregar_una_fuente_es_solo_declararla(api, tmp_path):
    nueva = replace(CONTRATOS, nombre="adiciones", dataset="abcd-1234", huella={})
    ingerir(api, tmp_path)
    assert ingerir(api, tmp_path, fuente=nueva)["filas_descargadas"] == 6
    assert len(list(tmp_path.glob("adiciones/mes=*/adiciones.parquet"))) == 2
    assert contar(tmp_path) == 6  # No toca lo que ya había de contratos.


def test_la_carga_completa_ignora_las_huellas(api, tmp_path):
    ingerir(api, tmp_path)
    assert ingerir(api, tmp_path, completa=True)["meses_descargados"] == 2


def test_una_descarga_incompleta_conserva_lo_anterior(api, tmp_path):
    ingerir(api, tmp_path)
    api.version = 2
    api.contratos.append(contrato("F2", "2026-02-11"))
    api.filas_que_se_pierden = 1
    with pytest.raises(DescargaIncompleta, match="2026-02"):
        ingerir(api, tmp_path)
    assert contar(tmp_path) == 6

    api.filas_que_se_pierden = 0
    assert ingerir(api, tmp_path)["meses_descargados"] == 1  # El mes fallido se reintenta.
    assert contar(tmp_path) == 7


def test_reintenta_si_la_api_falla_un_momento(api, tmp_path):
    api.fallos_pendientes = 2
    assert ingerir(api, tmp_path)["meses_descargados"] == 2


def test_una_fuente_vacia_es_un_error(tmp_path):
    with pytest.raises(DescargaIncompleta):
        ingerir(ApiFalsa([]), tmp_path)


def test_nunca_se_piden_datos_personales():
    prohibidas = ("documento_proveedor", "proveedor_adjudicado", "cuenta", "banco", "representante")
    for columna in (c for fuente in MENSUALES for c in fuente.columnas):
        if columna.startswith("case(tipodocproveedor='NIT',proveedor_adjudicado,true,"):
            continue  # Única excepción: el nombre, y solo cuando es una empresa.
        assert not any(p in columna for p in prohibidas), columna
