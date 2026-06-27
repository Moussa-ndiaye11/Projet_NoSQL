"""
=============================================================================
INJECTION NEO4J — Graphe d'interactions clients/produits
=============================================================================
Noeuds créés :
  (:Customer {customer_id})
  (:Product  {product_id, category})

Relations créées :
  (:Customer)-[:PURCHASED {date, quantity, unit_price}]->(:Product)

Stratégie : MERGE (idempotent) + batches de paramètres via UNWIND
            pour éviter N requêtes unitaires bloquantes.
=============================================================================
"""

import os
import pandas as pd
import logging
from neo4j import GraphDatabase, exceptions

# ─── Configuration ─────────────────────────────────────────────────────────
NEO4J_URI  = os.getenv("NEO4J_URI",      "bolt://neo4j:7687")
NEO4J_USER = os.getenv("NEO4J_USER",     "neo4j")
NEO4J_PASS = os.getenv("NEO4J_PASSWORD", "password123")
BATCH_SIZE = 500

BASE_DIR   = os.path.dirname(os.path.abspath(__file__))
DATA_DIR   = os.path.join(BASE_DIR, "..", "data")
# Seulement les lignes avec customer_id valide
CLEAN_FILE = os.path.join(DATA_DIR, "clean_transactions_with_customer.csv")

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("inject_neo4j")

# ─── Requêtes Cypher ───────────────────────────────────────────────────────
CYPHER_CONSTRAINTS = [
    "CREATE CONSTRAINT IF NOT EXISTS FOR (c:Customer) REQUIRE c.customer_id IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (p:Product)  REQUIRE p.product_id  IS UNIQUE",
]

CYPHER_BATCH_INSERT = """
UNWIND $rows AS row
MERGE (c:Customer {customer_id: row.customer_id})
MERGE (p:Product  {product_id:  row.product_id})
  ON CREATE SET p.category = row.category
MERGE (c)-[r:PURCHASED {transaction_id: row.transaction_id}]->(p)
  ON CREATE SET
    r.date       = row.date,
    r.quantity   = row.quantity,
    r.unit_price = row.unit_price
"""


def create_constraints(session):
    for cql in CYPHER_CONSTRAINTS:
        try:
            session.run(cql)
        except exceptions.ClientError as e:
            logger.warning(f"Contrainte ignorée (déjà existante) : {e.message}")
    logger.info("[NEO4J] Contraintes d'unicité créées.")


def build_row_dict(row: pd.Series) -> dict:
    return {
        "transaction_id": row["transaction_id"],
        "customer_id":    row["customer_id"],
        "product_id":     row["product_id"],
        "category":       row["product_category"],
        "date":           row["transaction_date"],
        "quantity":       int(row["quantity"]),
        "unit_price":     float(row["unit_price"]),
    }


def inject(clean_path: str = CLEAN_FILE):
    logger.info(f"[NEO4J] Connexion → {NEO4J_URI}")

    try:
        driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS))
        driver.verify_connectivity()
        logger.info("[NEO4J] Connexion OK.")
    except Exception as e:
        logger.error(f"[NEO4J] Impossible de se connecter : {e}")
        return

    df = pd.read_csv(clean_path, dtype=str)
    logger.info(f"[NEO4J] {len(df):,} transactions avec customer_id à insérer.")

    inserted_total = 0
    error_total    = 0

    with driver.session() as session:
        create_constraints(session)

        for start in range(0, len(df), BATCH_SIZE):
            batch = df.iloc[start : start + BATCH_SIZE]
            rows  = []
            for _, row in batch.iterrows():
                try:
                    rows.append(build_row_dict(row))
                except Exception as e:
                    logger.warning(f"[NEO4J] Erreur ligne {row.get('transaction_id','?')}: {e}")
                    error_total += 1

            if not rows:
                continue

            try:
                session.run(CYPHER_BATCH_INSERT, rows=rows)
                inserted_total += len(rows)
            except Exception as e:
                logger.error(f"[NEO4J] Erreur batch [{start}:{start+BATCH_SIZE}] : {e}")
                error_total += len(rows)

            if (start // BATCH_SIZE) % 20 == 0:
                logger.info(f"[NEO4J] Progression : {start + len(batch):,}/{len(df):,}")

    driver.close()
    logger.info(f"\n[NEO4J] ✓ Injection terminée.")
    logger.info(f"  Traités : {inserted_total:,}")
    logger.info(f"  Erreurs : {error_total:,}")


if __name__ == "__main__":
    inject()
