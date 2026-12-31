"""Configuración del pipeline. Todo se puede cambiar con variables de entorno."""

import os
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
DIR_DATOS = Path(os.getenv("SECOP_DATA_DIR", RAIZ / "data")).resolve()
DIR_BRONCE = DIR_DATOS / "bronce"
RUTA_DUCKDB = DIR_DATOS / "secop.duckdb"
DIR_DBT = RAIZ / "dbt"
DIR_TABLERO = RAIZ / "tablero"

API = "https://www.datos.gov.co"
DATASET_CONTRATOS = "jbjy-vk9h"
DATASET_TRM = "32sa-8pi3"
DATASET_DIVIPOLA = "gdxc-w37w"

# Primer mes de firma que se carga (AAAA-MM).
MES_INICIAL = os.getenv("SECOP_MES_INICIAL", "2025-01")
FILAS_POR_PAGINA = 50_000
CONEXIONES = 6  # Tope global de descargas simultáneas, por cortesía con la API pública.

# Lista explícita de columnas: la fuente publica cédulas, cuentas bancarias y nombres de personas
# naturales. Lo que no está aquí nunca sale de la API, así que tampoco puede filtrarse después.
COLUMNAS_CONTRATOS = [
    "id_contrato",
    "proceso_de_compra",
    "codigo_entidad",
    "nit_entidad",
    "nombre_entidad",
    "departamento",
    "ciudad",
    "orden",
    "sector",
    "rama",
    "estado_contrato",
    "tipo_de_contrato",
    "modalidad_de_contratacion",
    "fecha_de_firma",
    "fecha_de_inicio_del_contrato",
    "fecha_de_fin_del_contrato",
    "codigo_proveedor",
    "tipodocproveedor",
    "es_pyme",
    "valor_del_contrato",
    "valor_pagado",
    "dias_adicionados",
    "ultima_actualizacion",
]
# El nombre del proveedor solo se pide cuando es una empresa; el filtro se aplica en el servidor.
NOMBRE_PROVEEDOR = (
    "case(tipodocproveedor='NIT',proveedor_adjudicado,true,'PERSONA NATURAL') as nombre_proveedor"
)
