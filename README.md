# Pipeline de contratación pública de Colombia

Descarga, depura y modela más de **2 millones de contratos del Estado colombiano** (SECOP II, 2025-2026) y los publica en un tablero que se actualiza solo.

**[Ver el tablero en línea](https://papiwilo74.github.io/secop-pipeline/)**

[![CI](https://github.com/papiwilo74/secop-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/papiwilo74/secop-pipeline/actions/workflows/ci.yml)

![Tablero](docs/tablero.png)

## Qué problema resuelve

El Estado publica sus contratos, pero la tabla original no sirve para responder "¿cuánto se contrató en mi departamento?": tiene 5,8 millones de filas y 95 columnas, errores que multiplican el total por siete, ausencias escritas de varias formas y datos personales mezclados con los públicos.

Este proyecto la convierte cada día en datos confiables y en un tablero que cualquiera puede consultar: periodistas, veedurías, proveedores que buscan qué entidades compran, o ciudadanos.

## Qué encontré en los datos

- **17 contratos multiplicaban el total por siete.** Sumar la columna de valor sin revisar da 2.352 billones de pesos; depurada, 326 billones. Uno de los errores es exactamente el cuadrado del valor pagado (24.024.000²) y otro es mil veces lo pagado.
- **La Ley de Garantías se ve a simple vista.** En enero de 2026 se firmaron 487.402 contratos; en febrero, con la contratación directa restringida por las elecciones, 22.252.
- **El 78 % de los contratos se firma por contratación directa**, aunque suma cerca de la mitad del valor.

Cifras con corte al 30 de diciembre de 2026, fecha de publicación de la fuente.

## Arquitectura

```mermaid
flowchart LR
    A[SECOP II<br>datos.gov.co] --> B
    T[TRM] --> B
    D[DIVIPOLA<br>DANE] --> B
    B[(Bronce<br>Parquet por mes<br>disco o S3)] --> P[(Plata<br>limpieza y reglas)]
    P --> O[(Oro<br>modelo estrella)]
    P --> Q[(Cuarentena)]
    O --> W[Tablero estático]
    Q --> W
```

| Capa | Herramienta | Qué hace |
|---|---|---|
| Ingesta | Python, httpx | Descarga paginada, en paralelo y con reintentos |
| Almacenamiento | Parquet en disco o en S3 | 2 millones de contratos en 88 MB, un archivo por mes |
| Transformación | dbt, DuckDB | 13 modelos, 37 pruebas de datos y 1 prueba unitaria |
| Orquestación | Dagster | Dependencias, programación diaria y resultados de las pruebas |
| Publicación | GitHub Actions y Pages | CI en cada cambio y tablero actualizado cada día |

### Modelo de datos

`fct_contratos` tiene una fila por contrato y se une con `dim_entidad`, `dim_proveedor`, `dim_departamento` y `dim_fecha`. Los contratos excluidos quedan en `contratos_en_cuarentena`, con el motivo.

## Decisiones de diseño

**Carga incremental sin marca de agua.** Lo habitual es pedir "lo modificado desde ayer", pero aquí no se puede: la fuente republica toda la tabla, así que la fecha de modificación es idéntica en todas las filas, y la columna `ultima_actualizacion` está vacía en un tercio de ellas. El pipeline compara primero la fecha de publicación y después una huella por mes (conteo, sumas y última fecha). Solo descarga los meses que cambiaron. Sin novedades, la ingesta pasa de 3 minutos a 1 segundo.

**Los errores no se borran, se aíslan.** Una prueba garantiza que cada contrato de bronce termina en la tabla de hechos o en cuarentena, exactamente una vez.

**Privacidad desde el origen.** La fuente publica cédulas, cuentas bancarias y nombres de personas naturales. Las columnas se piden una por una y esos datos nunca se descargan. El nombre del proveedor solo se solicita si se identifica con NIT.

**Escrituras atómicas.** Cada mes se descarga aparte, se compara con el conteo de la fuente y solo entonces reemplaza al anterior. Si algo falla, los datos previos siguen intactos y la siguiente ejecución retoma donde quedó.

**Sin servidor ni base de datos encendida.** Los datos cambian una vez al día, así que el tablero es un archivo estático generado por el pipeline. No hay nada que pagar, que se caiga o que tarde en despertar.

## Cómo escala

Cada pieza se puede cambiar sin tocar las demás.

| Cuando... | Qué se hace | Estado |
|---|---|---|
| Crece la historia | Nada: se descargan y transforman solo los meses que cambiaron. Sin novedades, la transformación baja de 17 a 4 segundos | Listo |
| Un disco no basta o varios equipos usan los datos | `SECOP_BRONCE=s3://bucket/prefijo` guarda bronce en S3, Cloudflare R2 o compatible | Listo, probado con un S3 simulado |
| Hace falta otra tabla de datos.gov.co | Declararla en [fuentes.py](src/secop/fuentes.py): hereda descarga incremental, controles y su nodo en Dagster | Listo |
| DuckDB se queda corto o muchas personas consultan a la vez | Cambiar el destino de dbt a MotherDuck, BigQuery o Snowflake, y adaptar el SQL propio de DuckDB | Siguiente paso |
| Los datos deben llegar en minutos | Haría falta otra fuente: datos.gov.co publica una vez al día | No aplica |

Spark o Kafka no aportarían nada con este volumen: todo cabe en un portátil.

## Cómo ejecutarlo

Necesitas [uv](https://docs.astral.sh/uv/). No hacen falta claves ni Docker.

```bash
uv sync
uv run dbt parse --project-dir dbt --profiles-dir dbt
uv run dagster job execute -m secop.definiciones -j todo
```

Luego abre `tablero/index.html`. La primera descarga tarda unos minutos, según la carga del portal.

Para ver el grafo y las pruebas en la interfaz de Dagster:

```bash
uv run dagster dev
```

Para ejecutar las pruebas:

```bash
uv run pytest
```

Con `-m "not nube"` no usan internet. La prueba del bucket descarga la primera vez una extensión de DuckDB.

| Variable | Por defecto | Para qué |
|---|---|---|
| `SECOP_MES_INICIAL` | `2025-01` | Primer mes de firma que se carga |
| `SECOP_DATA_DIR` | `data/` | Carpeta de datos |
| `SECOP_BRONCE` | `data/bronce` | Dónde se guardan los datos originales; admite `s3://bucket/prefijo` |

Para usar un bucket, instala el extra con `uv sync --extra nube` y define `AWS_ACCESS_KEY_ID` y `AWS_SECRET_ACCESS_KEY`. Si no es de Amazon, define también `AWS_ENDPOINT_URL`.

## Limitaciones

- Solo incluye SECOP II. Los contratos de SECOP I y de la Tienda Virtual están en otros datasets.
- No incluye los contratos sin fecha de firma (unos 65.000 en toda la fuente), que casi siempre están en aprobación o a la espera del proveedor.
- Las reglas de cuarentena detectan errores evidentes. Un cero de más en un contrato mediano puede pasar inadvertido.
- La huella no detecta un cambio que no altere el conteo, los valores ni la última fecha del mes. Para esos casos, los activos `contratos` y `modelos_dbt` admiten la opción `completa`.
- Si se modifica la lógica de un modelo incremental, hay que rehacerlo una vez con `dbt build --full-refresh`.
- El departamento es el de la entidad que contrata, no el lugar de ejecución.

## Fuentes

[SECOP II - Contratos Electrónicos](https://www.datos.gov.co/d/jbjy-vk9h) (CC BY-SA 4.0), [TRM](https://www.datos.gov.co/d/32sa-8pi3) y [DIVIPOLA](https://www.datos.gov.co/d/gdxc-w37w). Periodo de la Ley de Garantías: [Colombia Compra Eficiente](https://www.colombiacompra.gov.co/wp-content/uploads/2026/01/001-de-2026-Circular-Externa-LEY-DE-GARANTIAS-MAD_recortada-1.pdf).
