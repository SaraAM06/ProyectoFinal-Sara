# Iberian Medallion en un clúster Spark local (Docker)

Misma práctica (Bronze → Silver → Gold con Structured Streaming + Delta Lake), pero sobre un
clúster Spark standalone: 1 master + 2 workers + JupyterLab + un "watcher" que sustituye al Job File Arrival.

## Requisitos
Docker Desktop (o Docker Engine + Compose v2) con ~5 GB de RAM asignados.

## Arranque
```bash
docker compose up -d --build
docker compose logs -f pipeline          # el watcher queda esperando ficheros
```

## Ejecutar la práctica
```bash
# 1) Generar los JSON sucios y lanzar el pipeline completo una vez
docker compose exec jupyter python /app/src/pipeline.py --reset --generate

# 2) Simular "file arrival": suelta un fichero nuevo en data/landing/ (el watcher lo detecta solo)
cp data/landing/raw_orders_shipments.json data/landing/raw_orders_shipments_2.json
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
