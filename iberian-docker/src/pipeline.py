"""Orquestador."""
import glob, os, shutil, sys, time
import generate, bronze, audit, silver, gold, optimize, queries
from common import LANDING, CHECKPOINTS, LAKE, get_spark

STEPS = [("bronze", bronze), ("audit", audit), ("silver", silver),
         ("gold", gold), ("optimize", optimize), ("queries", queries)]


def run_all():
    spark = get_spark()
    try:
        for name, mod in STEPS:
            t0 = time.time()
            print(f"\n===== TAREA: {name} =====", flush=True)
            mod.run(spark)
            print(f"[{name}] OK en {time.time() - t0:.1f}s", flush=True)
    finally:
        spark.stop()


def snapshot():
    return {f: os.path.getmtime(f) for f in glob.glob(f"{LANDING}/*.json")}


def watch(poll=10):
    os.makedirs(LANDING, exist_ok=True)
    last = {}
    print(f"Vigilando {LANDING} cada {poll}s ...", flush=True)
    while True:
        cur = snapshot()
        if cur and cur != last:
            time.sleep(5)                      # esperar a que termine la copia del fichero
            if snapshot() == cur:
                print(f"Detectados cambios en landing: {len(cur)} ficheros. Lanzando pipeline.", flush=True)
                try:
                    run_all()
                    last = cur
                except Exception as e:         # no matar el watcher por un fallo puntual
                    print("Pipeline fallido:", e, flush=True)
                    last = cur
        time.sleep(poll)


if __name__ == "__main__":
    args = sys.argv[1:]
    if "--reset" in args:
        for p in (CHECKPOINTS, LAKE):
            shutil.rmtree(p, ignore_errors=True)
        print("Checkpoints y lakehouse borrados.")
    if "--generate" in args:
        generate.run()
    if "--watch" in args:
        watch()
    else:
        run_all()
