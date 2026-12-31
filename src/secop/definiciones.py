"""Orquestación con Dagster: qué se produce, de qué depende y cuándo se ejecuta."""

import os

import dagster as dg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets, get_asset_key_for_model

from secop import config, ingesta, tablero
from secop.socrata import Socrata

# dbt corre en otro proceso: así usa siempre la misma carpeta de datos que la ingesta.
os.environ["SECOP_DATA_DIR"] = config.DIR_DATOS.as_posix()

proyecto_dbt = DbtProject(project_dir=config.DIR_DBT, profiles_dir=config.DIR_DBT)
proyecto_dbt.prepare_if_dev()


class OpcionesContratos(dg.Config):
    completa: bool = False  # Ignora las huellas y vuelve a descargar todos los meses.


@dg.asset(key_prefix="bronce", group_name="bronce", kinds={"python", "parquet"})
def contratos(config: OpcionesContratos) -> dg.MaterializeResult:
    """Contratos de SECOP II. Solo se descargan los meses que cambiaron."""
    with Socrata() as api:
        return dg.MaterializeResult(
            metadata=ingesta.ingerir_contratos(api, completa=config.completa)
        )


@dg.asset(key_prefix="bronce", group_name="bronce", kinds={"python", "parquet"})
def trm() -> dg.MaterializeResult:
    """Tasa de cambio oficial, para expresar los contratos en dólares."""
    with Socrata() as api:
        return dg.MaterializeResult(metadata={"filas": ingesta.ingerir_trm(api)})


@dg.asset(key_prefix="bronce", group_name="bronce", kinds={"python", "parquet"})
def divipola() -> dg.MaterializeResult:
    """Departamentos y municipios según el DANE."""
    with Socrata() as api:
        return dg.MaterializeResult(metadata={"filas": ingesta.ingerir_divipola(api)})


@dbt_assets(manifest=proyecto_dbt.manifest_path, project=proyecto_dbt)
def modelos_dbt(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    """Plata y oro. Las pruebas de dbt aparecen en Dagster como asset checks."""
    yield from dbt.cli(["build"], context=context).stream()


@dg.asset(
    group_name="tablero",
    kinds={"javascript"},
    deps=[
        get_asset_key_for_model([modelos_dbt], modelo)
        for modelo in (
            "agg_mensual",
            "agg_entidades",
            "resumen_calidad",
            "contratos_en_cuarentena",
        )
    ],
)
def datos_tablero() -> dg.MaterializeResult:
    """Archivo que lee el tablero web."""
    return dg.MaterializeResult(metadata=tablero.exportar())


todo = dg.define_asset_job("todo", selection=dg.AssetSelection.all())

defs = dg.Definitions(
    assets=[contratos, trm, divipola, modelos_dbt, datos_tablero],
    jobs=[todo],
    schedules=[
        dg.ScheduleDefinition(
            name="diario", job=todo, cron_schedule="0 6 * * *", execution_timezone="America/Bogota"
        )
    ],
    resources={"dbt": DbtCliResource(project_dir=proyecto_dbt)},
)
