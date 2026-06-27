"""
=============================================================================
PIPELINE DE SYNCHRONISATION TEMPS RÉEL — simulate_purchase.py
=============================================================================
Simule l'achat d'un produit en temps réel. Une seule action métier
déclenche 3 écritures coordonnées :

  1. MongoDB   : décrémente le stock du produit + enregistre la transaction
  2. Redis     : pousse un événement dans un Stream (XADD) + incrémente
                 le Sorted Set top_products + met à jour la session active
  3. Neo4j     : crée/renforce la relation [:PURCHASED] Client -> Produit

Le script est asynchrone (asyncio) pour permettre l'écriture concurrente
dans les 3 bases sans bloquer sur la latence réseau de chacune.

Usage :
    python simulate_purchase.py --customer CUST-00042 --product PROD-101 --qty 2
    python simulate_purchase.py --random 10      # 10 achats aléatoires simulés
=============================================================================
"""

import os
import asyncio
import argparse
import json
import random
import logging
from datetime import datetime, timezone

from pymongo import MongoClient, ReturnDocument
from neo4j import GraphDatabase
import redis

# ─── Configuration ─────────────────────────────────────────────────────────
MONGO_URI    = os.getenv("MONGO_URI",      "mongodb://mongo1:27017,mongo2:27017,mongo3:27017/?replicaSet=rs0")
NEO4J_URI    = os.getenv("NEO4J_URI",      "bolt://neo4j:7687")
NEO4J_USER   = os.getenv("NEO4J_USER",     "neo4j")
NEO4J_PASS   = os.getenv("NEO4J_PASSWORD", "password123")
REDIS_HOST   = os.getenv("REDIS_HOST",     "redis")
REDIS_PORT   = int(os.getenv("REDIS_PORT", 6379))

ACTIVITY_STREAM_KEY = "activity_stream"   # Redis Stream pour les logs d'activité
SESSION_TTL_SECONDS  = 1800                # 30 minutes

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("simulate_purchase")


class PurchaseSimulator:
    """Orchestration de l'écriture coordonnée MongoDB + Redis + Neo4j."""

    def __init__(self):
        self.mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        self.mongo_db      = self.mongo_client["ecommerce"]
        self.mongo_col      = self.mongo_db["transactions"]
        self.mongo_products = self.mongo_db["products"]  # collection de stock

        self.redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)

        self.neo4j_driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS))

    def close(self):
        self.mongo_client.close()
        self.neo4j_driver.close()

    # ── Étape 1 : MongoDB ───────────────────────────────────────────────
    async def update_mongodb(self, tx_id: str, customer_id: str, product_id: str,
                              category: str, quantity: int, unit_price: float) -> dict:
        """
        Décrémente le stock (atomique via find_one_and_update) puis
        insère la transaction. Tout est fait dans un thread pour ne pas
        bloquer la boucle asyncio (pymongo est synchrone).
        """
        def _write():
            # Décrémentation atomique du stock (ne descend jamais sous 0)
            updated_product = self.mongo_products.find_one_and_update(
                {"_id": product_id, "stock": {"$gte": quantity}},
                {"$inc": {"stock": -quantity}},
                return_document=ReturnDocument.AFTER,
            )
            stock_ok = updated_product is not None

            doc = {
                "_id": tx_id,
                "customer_id": customer_id,
                "date": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
                "is_guest": customer_id is None,
                "items": [{
                    "product_id": product_id,
                    "category": category,
                    "quantity": quantity,
                    "unit_price": unit_price,
                }],
                "total_amount": round(quantity * unit_price, 2),
                "stock_decremented": stock_ok,
            }
            self.mongo_col.insert_one(doc)
            return doc

        return await asyncio.to_thread(_write)

    # ── Étape 2 : Redis ─────────────────────────────────────────────────
    async def update_redis(self, tx_id: str, customer_id: str, product_id: str,
                            category: str, quantity: int, unit_price: float):
        """
        - XADD : log d'activité dans un Stream (remplace pub/sub pour la
          persistance et le replay possible par des consommateurs).
        - ZINCRBY : classement des produits les plus vendus.
        - HSET + EXPIRE : session active du client (panier temporaire 30 min).
        """
        def _write():
            pipe = self.redis_client.pipeline(transaction=False)

            # Stream d'activité (event sourcing léger)
            pipe.xadd(ACTIVITY_STREAM_KEY, {
                "tx_id": tx_id,
                "customer_id": customer_id or "guest",
                "product_id": product_id,
                "quantity": quantity,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }, maxlen=10000, approximate=True)

            # Classement produits
            pipe.zincrby("top_products", quantity, product_id)
            pipe.zincrby("sales_by_category", quantity, category)

            # Session active
            if customer_id:
                session_key = f"session:{customer_id}"
                pipe.hset(session_key, mapping={
                    "customer_id":  customer_id,
                    "last_product": product_id,
                    "last_category": category,
                    "total_spent":  quantity * unit_price,
                })
                pipe.expire(session_key, SESSION_TTL_SECONDS)

            return pipe.execute()

        return await asyncio.to_thread(_write)

    # ── Étape 3 : Neo4j ─────────────────────────────────────────────────
    async def update_neo4j(self, tx_id: str, customer_id: str, product_id: str,
                            category: str, quantity: int, unit_price: float):
        """Crée/renforce la relation [:PURCHASED] entre client et produit."""
        if not customer_id:
            logger.info(f"[NEO4J] tx={tx_id} ignorée (commande invitée, pas de customer_id).")
            return None

        cypher = """
        MERGE (c:Customer {customer_id: $customer_id})
        MERGE (p:Product  {product_id:  $product_id})
          ON CREATE SET p.category = $category
        MERGE (c)-[r:PURCHASED {transaction_id: $tx_id}]->(p)
          ON CREATE SET
            r.date       = $date,
            r.quantity   = $quantity,
            r.unit_price = $unit_price
        RETURN c.customer_id AS customer, p.product_id AS product
        """

        def _write():
            with self.neo4j_driver.session() as session:
                result = session.run(
                    cypher,
                    customer_id=customer_id,
                    product_id=product_id,
                    category=category,
                    tx_id=tx_id,
                    date=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
                    quantity=quantity,
                    unit_price=unit_price,
                )
                return result.single()

        return await asyncio.to_thread(_write)

    # ── Orchestration complète ──────────────────────────────────────────
    async def simulate_purchase(self, customer_id: str, product_id: str,
                                 category: str, quantity: int, unit_price: float) -> dict:
        """
        Exécute les 3 écritures EN PARALLÈLE (asyncio.gather).
        Note pédagogique : ceci illustre la cohérence à terme (eventual
        consistency) du modèle polyglotte — si Neo4j échoue après que
        MongoDB ait réussi, la transaction Mongo reste valide (le stock
        est décrémenté) mais le graphe de recommandation n'est pas à jour
        immédiatement. C'est un compromis assumé du théorème CAP : on
        privilégie la disponibilité (le client voit son achat confirmé
        tout de suite) sur la cohérence immédiate inter-bases.
        """
        tx_id = f"TX-RT-{int(datetime.now().timestamp() * 1000)}"

        logger.info(f"[PURCHASE] {tx_id} | customer={customer_id} | product={product_id} | qty={quantity}")

        results = await asyncio.gather(
            self.update_mongodb(tx_id, customer_id, product_id, category, quantity, unit_price),
            self.update_redis(tx_id, customer_id, product_id, category, quantity, unit_price),
            self.update_neo4j(tx_id, customer_id, product_id, category, quantity, unit_price),
            return_exceptions=True,
        )

        mongo_result, redis_result, neo4j_result = results

        report = {
            "transaction_id": tx_id,
            "mongodb": "OK" if not isinstance(mongo_result, Exception) else f"ERREUR: {mongo_result}",
            "redis":   "OK" if not isinstance(redis_result, Exception) else f"ERREUR: {redis_result}",
            "neo4j":   "OK" if not isinstance(neo4j_result, Exception) else f"ERREUR: {neo4j_result}",
        }

        for db, status in report.items():
            if db == "transaction_id":
                continue
            level = logging.INFO if status == "OK" else logging.ERROR
            logger.log(level, f"  -> {db}: {status}")

        return report


# ─── Données de démo pour les achats aléatoires ────────────────────────────
DEMO_PRODUCTS = [
    ("PROD-101", "Électronique", 450.00),  # Smartphone
    ("PROD-102", "Électronique", 25.00),   # Coque
    ("PROD-103", "Électronique", 89.00),   # Écouteurs
    ("PROD-201", "Mode", 39.90),
    ("PROD-301", "Maison", 120.00),
    ("PROD-401", "Sport", 65.50),
]


async def run_random_simulation(n: int):
    sim = PurchaseSimulator()
    try:
        for i in range(n):
            customer_id = f"CUST-{random.randint(1, 500):05d}"
            product_id, category, price = random.choice(DEMO_PRODUCTS)
            quantity = random.randint(1, 3)
            await sim.simulate_purchase(customer_id, product_id, category, quantity, price)
            await asyncio.sleep(0.2)  # petite pause pour simuler un flux réaliste
    finally:
        sim.close()


async def run_single_simulation(customer_id: str, product_id: str, quantity: int):
    sim = PurchaseSimulator()
    try:
        # Recherche de la catégorie/prix dans les données démo, sinon valeurs par défaut
        match = next((p for p in DEMO_PRODUCTS if p[0] == product_id), (product_id, "Autre", 9.99))
        _, category, price = match
        report = await sim.simulate_purchase(customer_id, product_id, category, quantity, price)
        print(json.dumps(report, indent=2, ensure_ascii=False))
    finally:
        sim.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Simulateur d'achat temps réel multi-bases")
    parser.add_argument("--customer", help="ID client (ex: CUST-00042)")
    parser.add_argument("--product",  help="ID produit (ex: PROD-101)")
    parser.add_argument("--qty", type=int, default=1, help="Quantité achetée")
    parser.add_argument("--random", type=int, help="Nombre d'achats aléatoires à simuler")
    args = parser.parse_args()

    if args.random:
        asyncio.run(run_random_simulation(args.random))
    elif args.customer and args.product:
        asyncio.run(run_single_simulation(args.customer, args.product, args.qty))
    else:
        parser.print_help()
