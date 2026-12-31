"""Almacenamiento de bronce. El resto del código no sabe si escribe en un disco o en la nube."""

import json
import os
import shutil
from pathlib import Path

import fsspec


class Almacen:
    def __init__(self, url: str | Path):
        self._fs, self._raiz = fsspec.core.url_to_fs(str(url))
        self._es_local = "file" in self._fs.protocol

    def _ruta(self, relativa: str) -> str:
        return f"{self._raiz}/{relativa}"

    def subir(self, local: Path, relativa: str) -> None:
        """Publica un archivo de forma atómica: quien lea verá el anterior o el nuevo, completos."""
        destino = self._ruta(relativa)
        if not self._es_local:
            self._fs.put_file(str(local), destino)  # En S3 un objeto se reemplaza de una vez.
            return
        Path(destino).parent.mkdir(parents=True, exist_ok=True)
        temporal = f"{destino}.tmp"
        shutil.copyfile(local, temporal)
        os.replace(temporal, destino)

    def leer_json(self, relativa: str) -> dict | None:
        try:
            return json.loads(self._fs.cat_file(self._ruta(relativa)))
        except FileNotFoundError:
            return None

    def escribir_json(self, contenido: dict, relativa: str) -> None:
        datos = json.dumps(contenido, indent=2, ensure_ascii=False).encode()
        destino = self._ruta(relativa)
        if not self._es_local:
            self._fs.pipe_file(destino, datos)
            return
        Path(destino).parent.mkdir(parents=True, exist_ok=True)
        Path(f"{destino}.tmp").write_bytes(datos)
        os.replace(f"{destino}.tmp", destino)
