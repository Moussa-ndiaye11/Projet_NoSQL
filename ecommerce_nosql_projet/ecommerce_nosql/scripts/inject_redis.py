"""
=============================================================================
INJECTION REDIS — Sorted Sets + Sessions actives
=============================================================================
1. TOP PRODUITS (Sorted Set)
   ZINCRBY top_products <quantity> <product_id>
   → Score = nombre total d'unités vendues

2. SESSIONS ACTIVES (Hash + TTL 30 min)
   Simule les derniers utilisateurs ayant acheté (fenêtre glissante)
   HSET session:<customer_id> last_product <pid> last_date <date> total_spent <amount>
   EXPIRE session:<customer_id> 1800

3. COMPTEUR DE VENTES PAR CATÉGORIE (Sorted Set bonus)
   ZINCRBY sales_by_category <quantity> <category>
=============================================================================
"""

import os
import pandas as pd
import redis
import logging

# ─── Configuration ─────────────────────────────────────────────────────────
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
REDIS_DB   = 0
BATCH_SIZE = 1000   # Nombre de commandes traitées par pipeline Redis

BASE_DIR   = os.path.dirname(os.path.abspath(__file__))
DATA_DIR   = os.path.join(BASE_DIR, "..", "data")
CLEAN_FILE = os.path.join(DATA_DIR, "clean_transactions_with_customer.csv")

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("inject_redis")

TOP_PRODUCTS_KEY    = "top_products"
SALES_CATEGORY_KEY  = "sales_by_category"
SESSION_TTL_SECONDS = 1800   # 30 minutes


def inject(clean_path: str = CLEAN_FILE):
    logger.info(f"[REDIS] Connexion → {REDIS_HOST}:{REDIS_PORT}")
    try:
        r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)
        r.ping()
        logger.info("[REDIS] Connexion OK.")
    except redis.ConnectionError as e:
        logger.error(f"[REDIS] Impossible de se connecter : {e}")
        return

    # Nettoyage préalable des clés concernées (pour une injection idempotente)
    r.delete(TOP_PRODUCTS_KEY, SALES_CATEGORY_KEY)
    logger.info("[REDIS] Clés existantes supprimées (injection propre).")

    df = pd.read_csv(clean_path, dtype=str)
    logger.info(f"[REDIS] {len(df):,} transactions à traiter.")

    processed = 0
    errors    = 0

    # ── Pipeline Redis par lots ────────────────────────────────────────────
    for start in range(0, len(df), BATCH_SIZE):
        batch = df.iloc[start : start + BATCH_SIZE]

        try:
            pipe = r.pipeline(transaction=False)  # pipeline non-transactionnel = plus rapide

            for _, row in batch.iterrows():
                try:
                    product_id  = row["product_id"]
                    customer_id = row["customer_id"]
                    category    = row["product_category"]
                    quantity    = int(row["quantity"])
                    date        = row["transaction_date"]
                    total       = float(row["total_amount"])

                    # 1. Top produits (Sorted Set — score = nb unités vendues)
                    pipe.zincrby(TOP_PRODUCTS_KEY, quantity, product_id)

                    # 2. Ventes par catégorie (Sorted Set — score = nb unités)
                    pipe.zincrby(SALES_CATEGORY_KEY, quantity, category)

                    # 3. Session active du client (Hash avec TTL)
                    session_key = f"session:{customer_id}"
                    pipe.hset(session_key, mapping={
                        "customer_id":   customer_id,
                        "last_product":  product_id,
                        "last_category": category,
                        "last_date":     date,
                        "total_spent":   total,
                    })
                    pipe.expire(session_key, SESSION_TTL_SECONDS)

                    processed += 1

                except Exception as e:
                    logger.warning(f"[REDIS] Erreur ligne {row.get('transaction_id','?')}: {e}")
                    errors += 1

            pipe.execute()

        except redis.RedisError as e:
            logger.error(f"[REDIS] Erreur pipeline batch [{start}:{start+BATCH_SIZE}] : {e}")
            errors += BATCH_SIZE

        if (start // BATCH_SIZE) % 10 == 0:
            logger.info(f"[REDIS] Progression : {start + len(batch):,}/{len(df):,}")

    # ── Résultats ─────────────────────────────────────────────────────────
    logger.info(f"\n[REDIS] ✓ Injection terminée.")
    logger.info(f"  Traités : {processed:,}")
    logger.info(f"  Erreurs : {errors:,}")

    # Affichage Top 5
    top5 = r.zrevrange(TOP_PRODUCTS_KEY, 0, 4, withscores=True)
    logger.info("\n  🏆 TOP 5 PRODUITS LES PLUS VENDUS :")
    for rank, (pid, score) in enumerate(top5, 1):
        logger.info(f"    #{rank} {pid} — {int(score):,} unités vendues")

    top_cat = r.zrevrange(SALES_CATEGORY_KEY, 0, 4, withscores=True)
    logger.info("\n  📦 TOP 5 CATÉGORIES :")
    for rank, (cat, score) in enumerate(top_cat, 1):
        logger.info(f"    #{rank} {cat} — {int(score):,} unités vendues")


if __name__ == "__main__":
    inject()
