"""Catálogo de fuentes. Agregar un dataset de datos.gov.co es declararlo aquí.

Las columnas se listan una por una a propósito: la fuente publica cédulas, cuentas bancarias y
nombres de personas naturales. Lo que no está aquí nunca sale de la API.
"""

from dataclasses import dataclass, field


@dataclass(frozen=True)
class FuenteMensual:
    """Tabla grande: se guarda un archivo por mes y solo se descargan los meses que cambian."""

    nombre: str
    descripcion: str
    dataset: str
    clave: str  # Identifica cada fila; sirve para comprobar que no hay repetidas.
    fecha: str  # Columna que decide a qué mes pertenece cada fila.
    columnas: tuple[str, ...]
    huella: dict[str, str]  # Agregados que delatan un cambio en el mes, además del conteo.

    @property
    def seleccion(self) -> str:
        return ",".join(self.columnas)


@dataclass(frozen=True)
class FuenteReferencia:
    """Tabla pequeña: se reemplaza completa en cada ejecución."""

    nombre: str
    descripcion: str
    dataset: str
    consulta: dict[str, str] = field(default_factory=dict)


CONTRATOS = FuenteMensual(
    nombre="contratos",
    descripcion="Contratos electrónicos de SECOP II.",
    dataset="jbjy-vk9h",
    clave="id_contrato",
    fecha="fecha_de_firma",
    columnas=(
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
        # El nombre solo se pide si el proveedor es una empresa; lo filtra el servidor.
        "case(tipodocproveedor='NIT',proveedor_adjudicado,true,'PERSONA NATURAL') "
        "as nombre_proveedor",
    ),
    huella={
        "ultima_actualizacion": "max(ultima_actualizacion)",
        "valor": "sum(valor_del_contrato)",
        "pagado": "sum(valor_pagado)",
    },
)

TRM = FuenteReferencia(
    nombre="trm",
    descripcion="Tasa de cambio oficial, para expresar los contratos en dólares.",
    dataset="32sa-8pi3",
    consulta={"select": "valor,vigenciadesde,vigenciahasta", "order": "vigenciadesde"},
)

DIVIPOLA = FuenteReferencia(
    nombre="divipola",
    descripcion="Departamentos y municipios según el DANE.",
    dataset="gdxc-w37w",
)

MENSUALES = (CONTRATOS,)
REFERENCIAS = (TRM, DIVIPOLA)
