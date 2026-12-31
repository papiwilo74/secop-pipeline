"""Configuración del pipeline. Todo se puede cambiar con variables de entorno."""

import os
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
DIR_DATOS = Path(os.getenv("SECOP_DATA_DIR") or RAIZ / "data").resolve()
RUTA_DUCKDB = DIR_DATOS / "secop.duckdb"
DIR_DBT = RAIZ / "dbt"
DIR_TABLERO = RAIZ / "tablero"

# Dónde vive la capa de bronce: una carpeta o un bucket compatible con S3 (s3://bucket/prefijo).
BRONCE = os.getenv("SECOP_BRONCE") or (DIR_DATOS / "bronce").as_posix()

API = "https://www.datos.gov.co"
# Primer mes que se carga de cada fuente mensual (AAAA-MM).
MES_INICIAL = os.getenv("SECOP_MES_INICIAL") or "2025-01"
FILAS_POR_PAGINA = 50_000
CONEXIONES = 6  # Tope global de descargas simultáneas, por cortesía con la API pública.
