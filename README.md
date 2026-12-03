# Implementación de una Arquitectura Medallón Sobre un Clúster Spark Local (Docker)

Autor/a: Sara Antón Madero

## Requisitos
Docker Desktop (o Docker Engine + Compose v2) con ~5 GB de RAM asignados.

## Arranque
```bash
docker compose up -d --build
docker compose logs -f pipeline          # el watcher queda esperando ficheros
```

## Ejecutar la práctica
```bash
# Generar los JSON sucios y lanzar el pipeline completo una vez
docker compose exec jupyter python /app/src/pipeline.py --reset --generate

# Simular "file arrival": suelta un fichero nuevo en data/landing/ (el watcher lo detecta solo)
cp data/landing/raw_orders_shipments.json data/landing/raw_orders_shipments_2.json
```

## Notebook del caso práctico (entregable)
`notebooks/Caso_Practico_Medallion_Polyglot.ipynb` es la plantilla del profesor adaptada al clúster Docker:
PySpark en Bronze y Gold, **Scala `Dataset[T]` en Silver**, Spark SQL y `OPTIMIZE ... ZORDER`.
Se ejecuta en JupyterLab (http://localhost:8888) con *Kernel → Restart Kernel and Run All Cells*.
Cierra antes otras sesiones de Spark: cada aplicación ocupa 2 de los 4 cores del clúster.
Trabaja en `data/polyglot/`, separado de la landing del watcher.

> **Dos recorridos, mismos resultados.** El pipeline automatizado (`src/`, Silver en PySpark) y el notebook
> (Silver en Scala) producen 134 clientes y 609 pedidos en Silver. Ver la memoria (`docs/`, apartado 5.9).

## Estado inicial de los datos
La prueba de ingesta incremental copia `raw_orders_shipments.json` como `raw_orders_shipments_2.json`
(Bronze pasa de 853 a 1.706 pedidos; Silver se queda en 609). Para volver al estado inicial:
```bash
docker compose stop pipeline
rm -rf data/lakehouse data/checkpoints data/export data/landing/raw_orders_shipments_2.json
docker compose exec jupyter python -c "import generate; generate.run()"
docker compose up -d --force-recreate pipeline
```

## Interfaces
| Qué | URL |
|---|---|
| Spark Master (workers, apps) | http://localhost:8080 |
| Worker 1 / Worker 2 | http://localhost:8081 / http://localhost:8082 |
| JupyterLab (driver interactivo) | http://localhost:8888 |
| UI de la app del pipeline | http://localhost:4041 |

## Power BI
Las tablas Gold se exportan a `data/export/*.csv`. En Power BI Desktop:
Obtener datos → Texto/CSV (o Carpeta) y cambia el origen de tus 3 tablas.

## Parar / limpiar
```bash
docker compose down
rm -rf data/lakehouse data/checkpoints data/export   # borrar datos
```
