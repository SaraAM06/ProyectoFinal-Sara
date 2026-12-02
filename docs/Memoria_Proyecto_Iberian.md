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
- `src/`: contiene los módulos Python de generación, ingesta, auditoría, transformación, consultas y orquestación.
- `data/landing/`: almacena los ficheros JSON de entrada.
- `data/checkpoints/`: guarda el estado de Structured Streaming para controlar qué ficheros ya se han procesado.
- `data/lakehouse/`: contiene las tablas Delta de las capas Bronze, Silver y Gold.
- `data/export/`: contiene los CSV preparados para Power BI.
- `evidencias/`: contiene las capturas de pantalla utilizadas para demostrar la ejecución y los resultados.
- `notebooks/`: incluye un notebook de caso práctico relacionado con la arquitectura Medallion.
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

Cada Worker está configurado con 2 núcleos y 1500 MB de memoria. El código de Spark limita cada aplicación a un máximo de 2 cores y configura 512 MB para el executor y 8 particiones de shuffle. El Master escucha en el puerto 7077 y los servicios se comunican entre sí usando los nombres de servicio de Docker Compose.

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

# 6. Resultados y explotación de los datos

## 6.1. Almacenamiento Delta

Los datos procesados se guardan en `data/lakehouse`. Cada tabla Delta contiene los ficheros de datos Parquet y un directorio `_delta_log` que registra las operaciones realizadas sobre la tabla. La separación por capas permite distinguir los datos originales, los datos depurados y los resultados preparados para consumo.

## 6.2. Power BI

Las tres exportaciones CSV se importan en Power BI Desktop mediante **Obtener datos > Texto/CSV**. El repositorio incluye el archivo `powerbi/iberian_logistics.pbix` y las capturas muestran tres páginas de informe: Comercial / Ventas, Operaciones / SLA Logístico y Fidelización / Segmentación RFM. Estas páginas permiten consultar los principales indicadores desde una perspectiva de negocio.

El proyecto exporta los datos a CSV porque Power BI Desktop no consume directamente las tablas Delta almacenadas localmente en el volumen del proyecto.

# 7. Ejecución del proyecto

Con los servicios Docker iniciados, la ejecución inicial indicada en el README es:

```bash
docker compose exec jupyter python /app/src/pipeline.py --reset --generate
docker compose logs -f pipeline
```

El parámetro `--reset` elimina los directorios de checkpoints y lakehouse para iniciar el procesamiento desde cero. `--generate` crea los ficheros JSON sintéticos. Después se ejecuta el pipeline completo. Para probar la detección de nuevos ficheros, el README propone copiar un JSON nuevo a `data/landing`; el watcher detectará el cambio y volverá a lanzar el proceso.

Para detener los contenedores:

```bash
docker compose down
```

Si se desea borrar también los datos generados, el README incluye la eliminación de `data/lakehouse`, `data/checkpoints` y `data/export`. Esta operación es destructiva y debe realizarse solo cuando se quiera reiniciar completamente el ejercicio.

# 8. Evidencias del desarrollo

Las siguientes capturas proceden de la carpeta `evidencias/` del repositorio. Se incorporan como pruebas visuales de la configuración, ejecución del pipeline, almacenamiento, consultas y dashboard. Las imágenes se encuentran en la subcarpeta `evidencias` junto a este documento Markdown.

## 8.1. Configuración del entorno Docker y Spark

![Estado de los servicios Docker Compose](../evidencias/00_cluster_docker_compose_ps.png)

*Evidencia: estado de los servicios del entorno Docker Compose.*

![Spark Master y dos Workers](../evidencias/00_spark_master_2_workers.png)

*Evidencia: interfaz del Spark Master con los dos Workers registrados.*

![Interfaz de la aplicación Spark](../evidencias/02_spark_ui_aplicacion.png)

*Evidencia: interfaz de la aplicación Spark y sus tareas ejecutadas.*

## 8.2. Ejecución e ingesta

![Logs del pipeline](../evidencias/01_pipeline_logs_tareas_ok.png)

*Evidencia: registros de ejecución donde se observan las fases del pipeline.*

![Logs de Bronze Streaming](../evidencias/03_bronze_streaming_logs.png)

*Evidencia: salida de los registros asociados a la ingesta Bronze.*

## 8.3. Almacenamiento y consultas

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
