"""Orquestación con Dagster: qué se produce, de qué depende y cuándo se ejecuta."""

import os

import dagster as dg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets, get_asset_key_for_model

from secop import config, fuentes, ingesta, tablero
from secop.almacen import Almacen
from secop.socrata import Socrata

# dbt corre en otro proceso: así usa siempre las mismas rutas que la ingesta.
os.environ["SECOP_DATA_DIR"] = config.DIR_DATOS.as_posix()
os.environ["SECOP_BRONCE"] = config.BRONCE

proyecto_dbt = DbtProject(project_dir=config.DIR_DBT, profiles_dir=config.DIR_DBT)
proyecto_dbt.prepare_if_dev()

almacen = Almacen(config.BRONCE)
EN_BRONCE = {"key_prefix": "bronce", "group_name": "bronce", "kinds": {"python", "parquet"}}


class Opciones(dg.Config):
    completa: bool = False  # Rehace todo en lugar de procesar solo lo que cambió.


def activo_mensual(fuente: fuentes.FuenteMensual) -> dg.AssetsDefinition:
    @dg.asset(name=fuente.nombre, description=fuente.descripcion, **EN_BRONCE)
    def activo(config: Opciones) -> dg.MaterializeResult:
        with Socrata() as api:
            resumen = ingesta.ingerir_mensual(api, almacen, fuente, completa=config.completa)
        return dg.MaterializeResult(metadata=resumen)

    return activo


def activo_referencia(fuente: fuentes.FuenteReferencia) -> dg.AssetsDefinition:
    @dg.asset(name=fuente.nombre, description=fuente.descripcion, **EN_BRONCE)
    def activo() -> dg.MaterializeResult:
        with Socrata() as api:
            filas = ingesta.ingerir_referencia(api, almacen, fuente)
        return dg.MaterializeResult(metadata={"filas": filas})

    return activo


@dbt_assets(manifest=proyecto_dbt.manifest_path, project=proyecto_dbt)
def modelos_dbt(context: dg.AssetExecutionContext, dbt: DbtCliResource, config: Opciones):
    """Plata y oro. Las pruebas de dbt aparecen en Dagster como asset checks."""
    orden = ["build", "--full-refresh"] if config.completa else ["build"]
    yield from dbt.cli(orden, context=context).stream()


@dg.asset(
    group_name="tablero",
    kinds={"javascript"},
    deps=[
        get_asset_key_for_model([modelos_dbt], modelo)
        for modelo in ("agg_mensual", "agg_entidades", "resumen_calidad", "contratos_en_cuarentena")
    ],
)
def datos_tablero() -> dg.MaterializeResult:
    """Archivo que lee el tablero web."""
    return dg.MaterializeResult(metadata=tablero.exportar())


todo = dg.define_asset_job("todo", selection=dg.AssetSelection.all())

defs = dg.Definitions(
    assets=[
        *map(activo_mensual, fuentes.MENSUALES),
        *map(activo_referencia, fuentes.REFERENCIAS),
        modelos_dbt,
        datos_tablero,
    ],
    jobs=[todo],
    schedules=[
        dg.ScheduleDefinition(
            name="diario", job=todo, cron_schedule="0 6 * * *", execution_timezone="America/Bogota"
        )
    ],
    resources={"dbt": DbtCliResource(project_dir=proyecto_dbt)},
)
