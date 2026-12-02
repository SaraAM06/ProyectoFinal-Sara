"""Genera los 2 JSON sucios en la landing zone."""
import json, os, random
from datetime import datetime, timedelta
from common import LANDING


def run():
    os.makedirs(LANDING, exist_ok=True)
    random.seed(42)

    cities = ["Madrid", "Barcelona", "Valencia", "Sevilla", "Bilbao", "Zaragoza", "Málaga"]
    segments_dirty = ["VIP", " vip ", "Estándar", "ESTANDAR", "Básico", "basico", None]

    customers = []
    for i in range(1, 151):
        city = random.choice(cities)
        segment = random.choice(segments_dirty)
        age = random.randint(20, 70)
        email = f"cliente{i}@iberianlogistics.es"
        if i % 15 == 0:
            age = -10
        elif i % 23 == 0:
            age = 999
        if i % 18 == 0:
            email = "correo_invalido_sin_arroba.com"
        rec = {
            "customer_id": f"CUST-{i:04d}", "full_name": f"Cliente {i}", "email": email,
            "city": city, "segment": segment, "age": int(age),
            "signup_date": (datetime(2025, 1, 1) + timedelta(days=random.randint(0, 300))).strftime("%Y-%m-%d"),
        }
        customers.append(rec)
        if i % 12 == 0:
            customers.append(rec.copy())
    for _ in range(5):
        customers.append({"customer_id": None, "full_name": "Usuario Fantasma",
                          "email": "null_user@error.es", "city": "Madrid", "segment": "VIP",
                          "age": 35, "signup_date": "2025-05-10"})

    categories = ["Electrónica", "Hogar", "Moda", "Deportes", "Alimentación"]
    carriers = ["ExpressIberia", "TransNorte", "EcoLogix", "RápidoSur"]
    statuses = ["DELIVERED", "IN_TRANSIT", "CANCELLED", "RETURNED", "delivered "]
    base_date = datetime(2026, 1, 1)

    orders = []
    for j in range(1, 801):
        cust_id = f"CUST-{random.randint(1, 160):04d}"
        category = random.choice(categories)
        carrier = random.choice(carriers)
        status = random.choice(statuses)
        qty = random.randint(1, 10)
        unit_price = round(random.uniform(15.0, 450.0), 2)
        shipping_cost = round(random.uniform(3.5, 25.0), 2)
        promised = random.choice([1, 2, 3, 5])
        actual = max(1, promised + random.choice([-1, 0, 0, 0, 1, 2, 4]))
        if j % 20 == 0: qty = -3
        if j % 25 == 0: unit_price = -99.99
        if j % 30 == 0: cust_id = None
        if j % 40 == 0: actual = None
        rec = {
            "order_id": f"ORD-{j:05d}", "customer_id": cust_id,
            "order_date": (base_date + timedelta(days=random.randint(0, 280))).strftime("%Y-%m-%d"),
            "product_category": category, "quantity": int(qty), "unit_price": float(unit_price),
            "shipping_cost": float(shipping_cost), "carrier": carrier, "delivery_status": status,
            "promised_delivery_days": int(promised),
            "actual_delivery_days": int(actual) if actual is not None else None,
        }
        orders.append(rec)
        if j % 15 == 0:
            orders.append(rec.copy())

    def dump(name, rows):
        with open(f"{LANDING}/{name}", "w", encoding="utf-8") as f:
            f.write("\n".join(json.dumps(r, ensure_ascii=False) for r in rows))

    dump("raw_customers.json", customers)
    dump("raw_orders_shipments.json", orders)
    print(f"Generados en {LANDING}: raw_customers.json ({len(customers)} filas), "
          f"raw_orders_shipments.json ({len(orders)} filas)")


if __name__ == "__main__":
    run()
