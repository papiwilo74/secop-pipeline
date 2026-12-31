"""Imita lo que el pipeline usa de datos.gov.co, para probarlo sin internet."""

import csv
import io
import re
from collections import defaultdict

import httpx

from secop.fuentes import CONTRATOS, DIVIPOLA, TRM
from secop.socrata import Socrata

COLUMNAS = [columna.split(" as ")[-1] for columna in CONTRATOS.columnas]


def contrato(id_contrato: str, fecha: str, **cambios) -> dict:
    fila = {
        "id_contrato": id_contrato,
        "proceso_de_compra": f"P-{id_contrato}",
        "codigo_entidad": "700",
        "nit_entidad": "899999",
        "nombre_entidad": "ALCALDÍA  DE PRUEBA",
        "departamento": "Antioquia",
        "ciudad": "No Definido",
        "orden": "Territorial",
        "sector": "Educación",
        "rama": "Ejecutivo",
        "estado_contrato": "En ejecución",
        "tipo_de_contrato": "Prestación de servicios",
        "modalidad_de_contratacion": "Contratación directa",
        "fecha_de_firma": f"{fecha}T10:00:00.000",
        "fecha_de_inicio_del_contrato": f"{fecha}T12:00:00.000",
        "fecha_de_fin_del_contrato": "2026-12-31T23:59:00.000",
        "codigo_proveedor": "1",
        "tipodocproveedor": "Cédula de Ciudadanía",
        "es_pyme": "No",
        "valor_del_contrato": "4000000",
        "valor_pagado": "0",
        "dias_adicionados": "0",
        "ultima_actualizacion": "",
        "nombre_proveedor": "PERSONA NATURAL",
    }
    return fila | cambios


def _csv(filas: list[dict], columnas: list[str]) -> bytes:
    salida = io.StringIO()
    escritor = csv.DictWriter(salida, columnas, quoting=csv.QUOTE_ALL)
    escritor.writeheader()
    escritor.writerows(filas)
    return salida.getvalue().encode()


class ApiFalsa:
    def __init__(self, contratos: list[dict]):
        self.contratos = contratos
        self.version = 1
        self.meses_pedidos: list[str] = []
        self.consultas_de_huellas = 0
        self.filas_que_se_pierden = 0
        self.fallos_pendientes = 0

    def cliente(self) -> Socrata:
        return Socrata(httpx.MockTransport(self._responder))

    def _responder(self, peticion: httpx.Request) -> httpx.Response:
        if self.fallos_pendientes:
            self.fallos_pendientes -= 1
            return httpx.Response(503)
        ruta, q = peticion.url.path, peticion.url.params
        if ruta.startswith("/api/views/"):
            return httpx.Response(200, json={"rowsUpdatedAt": self.version})
        if TRM.dataset in ruta:
            filas = [
                {
                    "valor": "4000",
                    "vigenciadesde": "2024-12-01T00:00:00.000",
                    "vigenciahasta": "2027-12-31T00:00:00.000",
                }
            ]
            return httpx.Response(200, content=_csv(filas, list(filas[0])))
        if DIVIPOLA.dataset in ruta:
            filas = [
                {"cod_dpto": "05", "dpto": "ANTIOQUIA", "cod_mpio": "05001"},
                {"cod_dpto": "05", "dpto": "ANTIOQUIA", "cod_mpio": "05002"},
                {"cod_dpto": "11", "dpto": "BOGOTÁ, D.C.", "cod_mpio": "11001"},
            ]
            return httpx.Response(200, content=_csv(filas, list(filas[0])))
        if ruta.endswith(".json"):
            self.consultas_de_huellas += 1
            return httpx.Response(200, json=self._huellas())
        mes = re.search(r">= '(\d{4}-\d{2})", q["$where"]).group(1)
        self.meses_pedidos.append(mes)
        filas = [c for c in self.contratos if c["fecha_de_firma"].startswith(mes)]
        filas = filas[: len(filas) - self.filas_que_se_pierden]
        desde = int(q["$offset"])
        return httpx.Response(200, content=_csv(filas[desde : desde + int(q["$limit"])], COLUMNAS))

    def _huellas(self) -> list[dict]:
        meses = defaultdict(list)
        for c in self.contratos:
            meses[c["fecha_de_firma"][:7]].append(c)
        return [
            {
                "mes": f"{mes}-01T00:00:00.000",
                "filas": str(len(filas)),
                "valor": str(sum(int(f["valor_del_contrato"]) for f in filas)),
                "pagado": str(sum(int(f["valor_pagado"]) for f in filas)),
            }
            for mes, filas in sorted(meses.items())
        ]
