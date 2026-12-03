# Documentación técnica del proyecto
## Arquitectura Medallion sobre un clúster Spark local con Docker

**Caso práctico:** Iberian Cloud Logistics & E-Commerce S.L.  
**Autora:** Sara Antón Madero  

---

## Índice

1. [Introducción y objetivo del proyecto](#1-introducción-y-objetivo-del-proyecto)
2. [Tecnologías y herramientas utilizadas](#2-tecnologías-y-herramientas-utilizadas)
3. [Arquitectura general y organización del repositorio](#3-arquitectura-general-y-organización-del-repositorio)
4. [Configuración del entorno Docker](#4-configuración-del-entorno-docker)
5. [Desarrollo del proyecto por fases](#5-desarrollo-del-proyecto-por-fases)
6. [Resultados y explotación de los datos](#6-resultados-y-explotación-de-los-datos)
7. [Ejecución del proyecto](#7-ejecución-del-proyecto)
8. [Evidencias del desarrollo](#8-evidencias-del-desarrollo)

---

# 1. Introducción y objetivo del proyecto

Este proyecto desarrolla una solución de ingeniería de datos para una empresa ficticia llamada **Iberian Cloud Logistics & E-Commerce S.L.** La empresa trabaja con información de clientes, pedidos y envíos que llega en ficheros JSON. Los datos de origen contienen errores intencionados, como registros duplicados, valores nulos, edades fuera de rango, correos electrónicos incorrectos, cantidades o precios negativos y pedidos asociados a clientes que no existen.

El objetivo es construir un proceso completo que permita recibir esos ficheros, almacenarlos, comprobar su calidad, limpiarlos y transformarlos para obtener información útil para el negocio. Para ello se utiliza la **arquitectura Medallion**, organizada en tres capas: Bronze, Silver y Gold. El procesamiento se ejecuta con Apache Spark en un clúster local levantado mediante Docker Compose.

Como resultado final se generan tres conjuntos de datos de análisis (*datamarts*) que se exportan a CSV y se utilizan en Power BI Desktop para construir un dashboard con información comercial, logística y de clientes.

# 2. Tecnologías y herramientas utilizadas

| Tecnología | Uso en el proyecto | Versión / detalle |
|---|---|---|
| Docker y Docker Compose | Crear y coordinar los contenedores que forman el entorno distribuido. | Compose v2 |
| Apache Spark | Procesamiento distribuido de los ficheros y transformaciones. | Spark Standalone; PySpark 3.5.3 |
| Python | Lenguaje utilizado para implementar el pipeline y sus fases. | Python 3.11 |
| Scala | Capa Silver del notebook con `Dataset[T]` fuertemente tipados, ejecutada con `spark-shell` contra el mismo clúster. | Scala 2.12 (incluido en Spark 3.5.3) |
| Delta Lake | Guardar las capas de datos en formato Delta, con su registro de transacciones. | delta-spark 3.2.1 |
| OpenJDK | Entorno Java necesario para ejecutar Spark. | OpenJDK 17 |
| JupyterLab | Entorno interactivo para trabajar y probar código y notebooks. | Incluido en la imagen Docker |
| Power BI Desktop | Crear informes y visualizaciones a partir de las tablas Gold exportadas. | Archivo `.pbix` incluido |
| JSON / CSV / Parquet | JSON como entrada, Delta/Parquet como almacenamiento y CSV para exportación. | Formatos de datos |

# 3. Arquitectura general y organización del repositorio

El entorno está formado por un Spark Master, dos Spark Workers, un contenedor Jupyter y un contenedor independiente que ejecuta el proceso de vigilancia de ficheros y lanza el pipeline. Los servicios comparten el directorio `data` del proyecto mediante un volumen de Docker, de forma que pueden acceder a los ficheros de entrada, checkpoints, tablas Delta y exportaciones.

El flujo general de los datos es el siguiente:

1. Ficheros JSON originales en `data/landing`.
2. Ingesta mediante Spark Structured Streaming hacia la capa Bronze.
3. Auditoría de calidad para contabilizar los principales problemas detectados.
4. Limpieza, normalización, eliminación de duplicados y validación de relaciones en Silver.
5. Agregaciones y creación de tres datamarts en Gold.
6. Optimización de las tablas Gold y exportación a CSV.
7. Consultas SQL de negocio y visualización de los resultados en Power BI.

## 3.1. Estructura principal de carpetas

- `Dockerfile`: define la imagen común que utilizan los contenedores.
- `docker-compose.yml`: describe los servicios, puertos, variables y volúmenes del entorno.
- `src/`: contiene los módulos Python de generación, ingesta, auditoría, transformación, consultas y orquestación, además de `notebook_helpers.py` (utilidades del notebook: `display()`, las celdas `%%sql` y `%%scala` y `register_table()`).
- `data/landing/`: almacena los ficheros JSON de entrada.
- `data/checkpoints/`: guarda el estado de Structured Streaming para controlar qué ficheros ya se han procesado.
- `data/lakehouse/`: contiene las tablas Delta de las capas Bronze, Silver y Gold.
- `data/export/`: contiene los CSV preparados para Power BI.
- `evidencias/`: contiene las capturas de pantalla utilizadas para demostrar la ejecución y los resultados.
- `notebooks/`: contiene `Caso_Practico_Medallion_Polyglot.ipynb`, el notebook del caso práctico (plantilla del profesor adaptada al clúster Docker), ejecutado en JupyterLab con sus salidas guardadas.
- `docs/`: esta memoria y la presentación del proyecto.
- `powerbi/`: contiene el informe de Power BI en formato PBIX.

# 4. Configuración del entorno Docker

La configuración se realiza mediante dos archivos: `Dockerfile` y `docker-compose.yml`. El Dockerfile construye una imagen común basada en Python 3.11 slim. Instala OpenJDK 17, PySpark 3.5.3, Delta Lake 3.2.1, pandas y JupyterLab. También incorpora los JAR de Delta Lake en la imagen para que los nodos puedan utilizarlos sin descargarlos durante la ejecución.

## 4.1. Servicios definidos en Docker Compose

| Contenedor | Función | Puerto publicado |
|---|---|---|
| `spark-master` | Coordina el clúster Spark y registra los Workers. | 8080 (interfaz web), 7077 (comunicación Spark) |
| `spark-worker-1` | Ejecuta tareas de procesamiento asignadas por el Master. | 8081 (interfaz web) |
| `spark-worker-2` | Segundo nodo de ejecución para repartir el trabajo. | 8082 (interfaz web) |
| `jupyter` | Proporciona JupyterLab y actúa como entorno interactivo/driver. | 8888 (JupyterLab), 4040 (Spark UI) |
| `pipeline` | Ejecuta el watcher que vigila la carpeta de entrada y lanza el pipeline. | 4041 (Spark UI de la aplicación) |

## 4.2. Recursos y comunicación

Cada Worker está configurado con 2 núcleos y 1500 MB de memoria. El código de Spark limita cada aplicación a un máximo de 2 cores (`spark.cores.max=2`), con 1 core por executor (`spark.executor.cores=1`), y configura 512 MB para el executor y 8 particiones de shuffle. Así, cada aplicación obtiene 2 executors, uno en cada Worker, y el clúster (4 cores en total) puede ejecutar a la vez dos aplicaciones, por ejemplo la sesión Python del notebook y su `spark-shell` de Scala. El Master escucha en el puerto 7077 y los servicios se comunican entre sí usando los nombres de servicio de Docker Compose.

El volumen compartido `./data:/data` permite que todos los contenedores accedan a las mismas rutas. Además, se montan los directorios `src` y `notebooks` para que los cambios en el código y los notebooks estén disponibles dentro de los contenedores.

## 4.3. Puesta en marcha

Desde una terminal situada en la carpeta raíz del repositorio se ejecutan:

```bash
docker compose up -d --build
docker compose ps
docker compose logs -f pipeline
```

El primer comando construye la imagen y arranca los servicios en segundo plano. El segundo permite comprobar el estado de los contenedores. El tercero muestra los registros del watcher y del pipeline.

## 4.4. Interfaces disponibles

- Spark Master: <http://localhost:8080>
- Worker 1: <http://localhost:8081>
- Worker 2: <http://localhost:8082>
- JupyterLab: <http://localhost:8888>
- Interfaz de la aplicación Spark del pipeline: <http://localhost:4041>

# 5. Desarrollo del proyecto por fases

## 5.1. Generación y preparación de los datos de entrada

El módulo `src/generate.py` crea dos ficheros JSON en `data/landing`: `raw_customers.json` y `raw_orders_shipments.json`. Se generan datos ficticios de clientes, pedidos y envíos. La generación introduce deliberadamente problemas para poder comprobar después las reglas de calidad: clientes duplicados, identificadores nulos, edades no válidas, correos sin arroba, cantidades y precios negativos, pedidos sin `customer_id` y fechas reales de entrega ausentes.

En el conjunto de clientes se generan 150 identificadores base y se añaden duplicados y registros con identificador nulo. En pedidos se generan 800 identificadores base y también se introducen duplicados y valores incorrectos. Los datos son sintéticos y se utilizan únicamente con fines académicos.

## 5.2. Capa Bronze: ingesta de datos

La capa Bronze conserva los datos recibidos en una primera zona de almacenamiento Delta. El módulo `src/bronze.py` utiliza Spark Structured Streaming para leer los ficheros JSON de landing. Se definen esquemas para clientes y pedidos, evitando depender de la inferencia automática del esquema.

La lectura está configurada con `maxFilesPerTrigger=1` y `trigger availableNow=True`. Esto permite procesar los ficheros disponibles en una ejecución y utilizar checkpoints para registrar el progreso. A cada registro se le añaden dos columnas técnicas: `_ingestion_timestamp`, con el momento de ingesta, y `_source_file`, con la ruta del fichero de origen.

Las tablas creadas son `bronze_customers` y `bronze_orders_shipments`.

## 5.3. Auditoría de calidad

Antes de limpiar los datos, `src/audit.py` realiza una revisión de Bronze. Cuenta el número total de filas y detecta identificadores nulos o vacíos, edades fuera del intervalo 18–100, correos sin el carácter `@`, cantidades o precios menores o iguales a cero, campos necesarios nulos y duplicados en las claves. Los resultados se muestran en los logs para conocer el estado inicial de los datos.

## 5.4. Capa Silver: limpieza y transformación

En Silver se preparan datos más consistentes para su análisis. El módulo `src/silver.py` aplica reglas diferentes a clientes y pedidos:

- **Clientes:** elimina identificadores nulos o vacíos y edades fuera del rango permitido; elimina duplicados por `customer_id`; normaliza el correo a minúsculas y sin espacios; sustituye los correos no válidos por un valor controlado; normaliza los segmentos a VIP, BASICO o ESTANDAR; convierte la edad a entero y `signup_date` a fecha.
- **Pedidos:** elimina pedidos sin `order_id` o `customer_id` y registros con `quantity` o `unit_price` no positivos; elimina duplicados por `order_id`; completa `actual_delivery_days` con `promised_delivery_days` cuando falta el dato; calcula `gross_amount`, `total_order_value`, `delay_days` e `is_on_time`; normaliza el estado y convierte las columnas de fecha y numéricas a sus tipos correspondientes.
- **Integridad referencial:** cruza los pedidos limpios con los clientes válidos mediante un `inner join`. De esta forma solo permanecen los pedidos cuyo `customer_id` existe en la tabla Silver de clientes.

Las tablas resultantes son `silver_customers` y `silver_orders_shipments`. En el código actual, estas tablas se escriben en modo `overwrite` en cada ejecución del pipeline, por lo que se reconstruyen a partir del contenido disponible en Bronze.

## 5.5. Capa Gold: datamarts para el análisis

La capa Gold contiene información agregada y orientada a responder preguntas del negocio. El módulo `src/gold.py` cruza clientes y pedidos de Silver y genera tres datamarts:

- **`gold_dm_sales_performance`:** agrupa las ventas por mes, ciudad, segmento y categoría de producto. Incluye número de pedidos, unidades vendidas, facturación bruta, importe total facturado y ticket medio. Para este análisis se excluyen los pedidos `CANCELLED`.
- **`gold_dm_logistics_sla`:** agrupa los envíos por transportista, ciudad y estado. Calcula el número de envíos, días prometidos y reales medios, retraso medio, porcentaje de entregas a tiempo y coste medio de envío.
- **`gold_dm_customer_360_rfm`:** resume la actividad de cada cliente mediante frecuencia de pedidos, valor monetario acumulado (LTV), ticket medio, fecha del último pedido, recencia y porcentaje de experiencia de entrega a tiempo. A partir de recencia, frecuencia y valor monetario asigna un segmento RFM: Champion, Loyal High-Value, At Risk / Churn o Regular.

## 5.6. Optimización y exportación

El módulo `src/optimize.py` aplica `OPTIMIZE` y `ZORDER BY` sobre las tres tablas Gold. Las columnas utilizadas son `city` y `product_category` para ventas, `carrier` y `city` para logística, y `rfm_tier` y `city` para clientes. Después, las tablas se convierten a pandas y se exportan como CSV en `data/export`, con codificación UTF-8 con BOM (`utf-8-sig`), para facilitar su importación en Power BI Desktop.

## 5.7. Consultas SQL de negocio

El módulo `src/queries.py` registra las tablas Delta como vistas temporales y ejecuta cuatro consultas Spark SQL:

- Identificar las cinco combinaciones de ciudad y categoría con mayor facturación y su ticket medio.
- Encontrar el transportista con peor porcentaje de entregas a tiempo entre los envíos `DELIVERED` y calcular su retraso medio.
- Contar los clientes de cada segmento RFM y calcular el peso de cada segmento sobre el LTV total.
- Calcular el número y porcentaje de pedidos descartados al pasar de Bronze a Silver.

## 5.8. Orquestación y detección de nuevos ficheros

`src/pipeline.py` coordina las fases en el siguiente orden: Bronze, auditoría, Silver, Gold, optimización y consultas. También incluye un modo watcher que revisa periódicamente la carpeta landing. Cuando detecta cambios estables en los ficheros JSON, inicia de nuevo el pipeline. El servicio `pipeline` de Docker Compose arranca en este modo.

## 5.9. Dos recorridos sobre el mismo clúster: pipeline y notebook

El proyecto contiene dos formas de ejecutar la arquitectura Medallion sobre el mismo clúster. Comparten reglas de negocio y producen los mismos resultados (134 clientes y 609 pedidos en Silver), pero tienen objetivos distintos:

| | Pipeline automatizado (`src/`) | Notebook del caso práctico (`notebooks/`) |
|---|---|---|
| Finalidad | Automatización: vigila la landing y se relanza al llegar ficheros | Entregable de la plantilla del profesor, con ejercicios y salidas |
| Ingesta Bronze | Structured Streaming incremental con checkpoints | Carga por lotes (`spark.read` + `repartition(4)`), como pide la plantilla |
| Capa Silver | PySpark (DataFrames), `src/silver.py` | **Scala `Dataset[T]`** con *case classes*, `object SilverRules extends Serializable` y `joinWith` |
| Rutas de datos | `data/landing` y `data/lakehouse` | `data/polyglot` (separado para no activar el watcher) |
| Tablas | Delta por ruta | Tablas Delta externas en la base `iberian_logistics_db` |

El requisito de implementar Silver en Scala con tipado fuerte corresponde a la plantilla del caso práctico y se cumple en el notebook. El pipeline implementa la misma lógica en PySpark, y ambos dan el mismo resultado, por lo que se tratan como dos recorridos equivalentes. Las capturas de las consultas SQL de la sección 8.3 proceden del notebook.

# 6. Resultados y explotación de los datos

## 6.1. Almacenamiento Delta

Los datos procesados se guardan en `data/lakehouse`. Cada tabla Delta contiene los ficheros de datos Parquet y un directorio `_delta_log` que registra las operaciones realizadas sobre la tabla. La separación por capas permite distinguir los datos originales, los datos depurados y los resultados preparados para consumo.

## 6.2. Power BI

Las tres exportaciones CSV se importan en Power BI Desktop mediante **Obtener datos > Texto/CSV**. El repositorio incluye el archivo `powerbi/iberian_logistics.pbix` y las capturas muestran tres páginas de informe: Comercial / Ventas, Operaciones / SLA Logístico y Fidelización / Segmentación RFM. Estas páginas permiten consultar los principales indicadores desde una perspectiva de negocio.

El proyecto exporta los datos a CSV porque Power BI Desktop no consume directamente las tablas Delta almacenadas localmente en el volumen del proyecto.

## 6.3. Verificación del clúster y paralelismo

Al ejecutar el notebook, `sc.defaultParallelism` devolvió **2**. En Spark Standalone este valor es el total de cores asignados a la aplicación, no los del clúster. Cada Worker tiene 2 cores (4 en total), pero la aplicación está limitada a `spark.cores.max=2`, con `spark.executor.cores=1`. El resultado son **2 executors de 1 core, uno en cada Worker**. El límite es deliberado: deja libres los otros 2 cores para la segunda aplicación que necesita el notebook (el `spark-shell` de Scala) y para el watcher.

Para comprobar el reparto del trabajo se distribuyeron 10.000 registros en 8 particiones de 1.250 registros. Cada tarea devolvió el nombre del contenedor donde se ejecutó:

| Executor (contenedor) | IP | Particiones | Registros procesados |
|---|---|---|---|
| `f41298dfdf67` | 172.19.0.3 | 0, 3, 5 (3 particiones) | 3.750 |
| `bb1b07abdae2` | 172.19.0.5 | 1, 2, 4, 6, 7 (5 particiones) | 6.250 |

Los dos Workers procesaron datos, lo que confirma que el trabajo se ejecuta de forma distribuida. El reparto no es exactamente 4 + 4 porque Spark asigna tareas a medida que cada core queda libre. La interfaz de la aplicación (pestaña *Executors*) muestra el driver y los 2 executors:

![Pestaña Executors de la Spark UI: driver y 2 executors](../evidencias/02b_spark_ui_executors.png)

*Evidencia: pestaña Executors de la Spark UI (http://localhost:4040) durante la ejecución del notebook.*

## 6.4. Calidad de los datos en Bronze

La auditoría (`audit.py` y el ejercicio 2 del notebook) cuenta los problemas **por regla** sobre las filas de Bronze. Las reglas se solapan y los duplicados se cuentan también, por lo que los recuentos no se suman entre sí:

| Tabla | Total | Clave nula | Fuera de rango / no válidos | Email sin `@` | Duplicados |
|---|---:|---:|---|---:|---:|
| `bronze_customers` | 167 | 5 (`customer_id`) | 18 con edad fuera de [18, 100] | 12 | 12 |
| `bronze_orders_shipments` | 853 | 0 (`order_id`) y 52 (`customer_id`) | 53 con `quantity <= 0` y 42 con `unit_price <= 0` | n/a | 53 |

Además, 26 filas (20 pedidos distintos) tenían `actual_delivery_days` nulo; se imputan con los días prometidos. Los 52 pedidos sin `customer_id` son 26 registros únicos más sus copias duplicadas.

El paso a Silver descarta los registros aplicando las reglas **en orden** (cada fila se cuenta en el primer motivo que la excluye), de modo que los motivos sí suman el total descartado:

| Tabla | Bronze | Silver | Descartadas | % descarte | Desglose secuencial |
|---|---:|---:|---:|---:|---|
| Clientes | 167 | 134 | 33 | 19,76 % | `customer_id` nulo (5) + edad fuera de [18, 100] (18) + duplicados (10) |
| Pedidos | 853 | 609 | 244 | 28,60 % | `customer_id` nulo (52) + cantidad o precio no positivos (53) + duplicados (22) + pedidos de clientes no válidos o inexistentes (117) |

La principal causa de descarte en pedidos es la **integridad referencial**: 117 de los 244 descartes (48 %) corresponden a pedidos cuyo cliente no existe en Silver.

## 6.5. Respuestas a las preguntas de negocio

**Pregunta 1. Las 5 combinaciones de ciudad y categoría con mayor facturación y su ticket medio** (sin pedidos cancelados):

| # | Ciudad | Categoría | Facturación total | Ticket medio |
|---:|---|---|---:|---:|
| 1 | Bilbao | Moda | 33.259,08 € | 1.511,78 € |
| 2 | Zaragoza | Electrónica | 33.002,19 € | 1.833,46 € |
| 3 | Barcelona | Electrónica | 32.312,99 € | 1.900,76 € |
| 4 | Bilbao | Alimentación | 31.508,37 € | 1.658,34 € |
| 5 | Bilbao | Deportes | 27.769,53 € | 1.388,48 € |

**Pregunta 2. Operador logístico con peor SLA on-time en envíos `DELIVERED`:** el peor es **TransNorte**, con un **57,32 %** de entregas a tiempo y **0,93 días** de retraso medio.

| Transportista | Envíos | % on-time | Retraso medio (días) |
|---|---:|---:|---:|
| TransNorte | 82 | 57,32 % | 0,93 |
| RápidoSur | 62 | 62,90 % | 0,39 |
| EcoLogix | 56 | 64,29 % | 0,84 |
| ExpressIberia | 59 | 66,10 % | 0,68 |

**Pregunta 3. Clientes por segmento RFM y LTV acumulado** (129 clientes activos, 637.386,90 € de LTV total):

| Segmento | Clientes | LTV acumulado | % del LTV total |
|---|---:|---:|---:|
| Loyal High-Value | 30 | 203.486,27 € | 31,93 % |
| Champion | 21 | 203.263,76 € | 31,89 % |
| Regular | 58 | 171.714,47 € | 26,94 % |
| At Risk / Churn | 20 | 58.922,40 € | 9,24 % |

**Pregunta 4. Porcentaje de pedidos descartados de Bronze a Silver:** de **853** pedidos, pasan **609**; se descartan **244**, el **28,60 %**.

## 6.6. Prueba de ingesta incremental y la cifra de la pregunta 4

Para demostrar la ingesta incremental se copió `raw_orders_shipments.json` como `raw_orders_shipments_2.json` en la landing. El watcher lo detectó y relanzó el pipeline: `bronze_orders_shipments` pasó de **853 a 1.706** filas (Structured Streaming solo leyó el fichero nuevo, y `bronze_customers` se mantuvo en 167), mientras que `silver_orders_shipments` se quedó en **609**, porque la deduplicación por `order_id` elimina las copias. Esto confirma que el pipeline es idempotente ante reenvíos.

Esta prueba tiene un efecto sobre la pregunta 4: con el segundo fichero en la landing, Bronze contiene 1.706 filas y la consulta `queries.py` daría 64,30 % de descarte, pero ese valor refleja el reenvío duplicado y no la calidad de los datos de origen. **La cifra válida de calidad es el 28,60 %**, calculada con una sola entrega de pedidos (853 filas), que es la que usan el notebook y la presentación. El estado final del repositorio se deja sin el fichero `_2` y con los datos regenerados desde cero para que el pipeline y el notebook den el mismo resultado.

## 6.7. Conclusiones de negocio

- **Ventas.** La facturación se concentra en Bilbao, que ocupa 3 de las 5 primeras combinaciones (Moda, Alimentación y Deportes). Electrónica destaca por el ticket medio más alto, con 1.900,76 € en Barcelona y 1.833,46 € en Zaragoza. Conviene reforzar la oferta de Electrónica en esas ciudades y proteger el volumen de Bilbao.
- **Logística.** Ningún transportista supera el 70 % de entregas a tiempo; la media ponderada de los 259 envíos entregados es de 62,2 %. TransNorte es el peor (57,32 %) y está 8,8 puntos por debajo de ExpressIberia (66,10 %). Procede revisar con TransNorte los plazos prometidos y las penalizaciones del contrato. RápidoSur, aunque es la segunda peor en % on-time, tiene el menor retraso medio (0,39 días), lo que indica que sus incumplimientos son leves.
- **Clientes.** Champion y Loyal High-Value son 51 clientes (39,5 % de la base) y aportan el 63,82 % del LTV: son el grupo a fidelizar. Los 20 clientes At Risk / Churn (15,5 %) suman 58.922,40 €, un LTV medio de unos 2.946 € por cliente, por lo que una campaña de reactivación tiene un valor claro.
- **Calidad del dato.** Se descarta el 19,76 % de los clientes y el 28,60 % de los pedidos. La mayor causa en pedidos son las referencias a clientes inexistentes o no válidos (48 % de los descartes), lo que apunta a validar la integridad referencial en origen. Además, 20 pedidos distintos carecen de días reales de entrega y se imputan con los prometidos, lo que favorece ligeramente el cálculo del SLA.
- **Limitación.** Los datos son sintéticos y generados con una semilla fija; las conclusiones sirven para demostrar el análisis, no para tomar decisiones reales.

# 7. Ejecución del proyecto

Con los servicios Docker iniciados, la ejecución inicial es:

```bash
docker compose exec jupyter python /app/src/pipeline.py --reset --generate
docker compose logs -f pipeline
```

El parámetro `--reset` elimina los directorios de checkpoints y lakehouse para iniciar el procesamiento desde cero. `--generate` crea los ficheros JSON sintéticos. Después se ejecuta el pipeline completo. Para probar la detección de nuevos ficheros, puedes copiar un JSON nuevo a `data/landing`; el watcher detectará el cambio y volverá a lanzar el proceso.

Para ejecutar el notebook del caso práctico, abre JupyterLab en <http://localhost:8888>, entra en `notebooks/`, abre `Caso_Practico_Medallion_Polyglot.ipynb` y selecciona *Kernel > Restart Kernel and Run All Cells*. Antes conviene cerrar otras sesiones de Spark, porque cada aplicación ocupa 2 de los 4 cores del clúster (el notebook usa 2 para Python y 2 para las celdas Scala). El notebook trabaja en `data/polyglot/` y no activa el watcher.

Para dejar el repositorio en su estado inicial (sin el fichero `raw_orders_shipments_2.json` de la prueba incremental):

```bash
docker compose stop pipeline
rm -rf data/lakehouse data/checkpoints data/export data/landing/raw_orders_shipments_2.json
docker compose exec jupyter python -c "import generate; generate.run()"
docker compose up -d --force-recreate pipeline
```

Para detener los contenedores:

```bash
docker compose down
```

# 8. Evidencias del desarrollo

Las siguientes capturas proceden de la carpeta `evidencias/` del repositorio. Se incorporan como pruebas visuales de la configuración, ejecución del pipeline, almacenamiento, consultas y dashboard. Las imágenes se encuentran en la subcarpeta `evidencias` junto a este documento Markdown.

## 8.1. Configuración del entorno Docker y Spark

![Estado de los servicios Docker Compose](../evidencias/00_cluster_docker_compose_ps.png)

*Evidencia: estado de los servicios del entorno Docker Compose (imagen `iberian-spark:latest`, Spark Master, 2 Workers, Jupyter y watcher).*

![Spark Master y dos Workers](../evidencias/00_spark_master_2_workers.png)

*Evidencia: interfaz del Spark Master con los dos Workers registrados.*

![Interfaz de la aplicación Spark](../evidencias/02_spark_ui_aplicacion.png)

*Evidencia: aplicaciones `iberian_medallion` del pipeline completadas, con su duración.*

La pestaña *Executors* con el driver y los 2 executors del notebook se muestra en la sección 6.3.

## 8.2. Ejecución e ingesta

![Logs del pipeline](../evidencias/01_pipeline_logs_tareas_ok.png)

*Evidencia: registros de ejecución donde se observan las fases del pipeline.*

![Logs de Bronze Streaming](../evidencias/03_bronze_streaming_logs.png)

*Evidencia: salida de los registros asociados a la ingesta Bronze.*

## 8.3. Almacenamiento y consultas

Las capturas de las cuatro consultas SQL proceden de las celdas `%%sql` del notebook ejecutado sobre el clúster.

![Tablas Delta del Lakehouse](../evidencias/04_lakehouse_tablas_delta.png)

*Evidencia: estructura del lakehouse con las tablas Bronze, Silver y Gold.*

![Consulta SQL de ventas](../evidencias/05_consultas_sql_negocio_1.png)

*Evidencia: resultado de la consulta de facturación por ciudad y categoría.*

![Consulta SQL de logística](../evidencias/05_consultas_sql_negocio_2.png)

*Evidencia: resultado de la consulta de SLA por transportista.*

![Consulta SQL de clientes](../evidencias/05_consultas_sql_negocio_3.png)

*Evidencia: resultado del análisis de clientes por segmento RFM y LTV.*

![Consulta SQL de calidad](../evidencias/05_consultas_sql_negocio_4.png)

*Evidencia: comparación del volumen de registros entre Bronze y Silver.*

## 8.4. Dashboard en Power BI

![Dashboard Comercial y Ventas](../evidencias/06_dashboard_power_bi_1.png)

*Evidencia: página Comercial / Ventas del informe Power BI.*

![Dashboard Operaciones y SLA Logístico](../evidencias/06_dashboard_power_bi_2.png)

*Evidencia: página Operaciones / SLA Logístico del informe Power BI.*

![Dashboard Fidelización y RFM](../evidencias/06_dashboard_power_bi_3.png)

*Evidencia: página Fidelización / Segmentación RFM del informe Power BI.*
