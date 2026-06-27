"""
=============================================================================
INJECTION MONGODB — Structure Document (Commandes imbriquées)
=============================================================================
Stratégie : Bulk Insert avec pymongo.InsertMany
Chaque transaction devient un document :
{
  "_id": "TX-2026000123",
  "customer_id": "CUST-45892",
  "date": "2025-03-12T14:22:01",
  "items": [{"product_id": ..., "category": ..., "quantity": ..., "unit_price": ...}],
  "total_amount": 450.00,
  "is_guest": false
}
=============================================================================
"""

import os
import pandas as pd
from pymongo import MongoClient, errors
from pymongo.operations import InsertOne
import logging

# ─── Configuration ─────────────────────────────────────────────────────────
MONGO_URI    = os.getenv("MONGO_URI", "mongodb://mongo1:27017,mongo2:27017,mongo3:27017/?replicaSet=rs0")
DB_NAME      = "ecommerce"
COLLECTION   = "transactions"
BATCH_SIZE   = 500   # Bulk insert par lots de 500

BASE_DIR  = os.path.dirname(os.path.abspath(__file__))
DATA_DIR  = os.path.join(BASE_DIR, "..", "data")
CLEAN_FILE = os.path.join(DATA_DIR, "clean_transactions.csv")

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("inject_mongodb")


def row_to_document(row: pd.Series) -> dict:
    """Transforme une ligne CSV en document MongoDB structuré."""
    return {
        "_id": row["transaction_id"],
        "customer_id": row["customer_id"] if row["has_customer"] == "True" else None,
        "date": row["transaction_date"],
        "is_guest": row["has_customer"] != "True",
        "items": [
            {
                "product_id":   row["product_id"],
                "category":     row["product_category"],
                "quantity":     int(row["quantity"]),
                "unit_price":   float(row["unit_price"]),
            }
        ],
        "total_amount": float(row["total_amount"]),
    }


def inject(clean_path: str = CLEAN_FILE):
    logger.info(f"[MONGO] Connexion → {MONGO_URI}")
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)

    try:
        client.admin.command("ping")
        logger.info("[MONGO] Connexion OK.")
    except errors.ServerSelectionTimeoutError as e:
        logger.error(f"[MONGO] Impossible de se connecter : {e}")
        return

    db  = client[DB_NAME]
    col = db[COLLECTION]

    # Index unique sur _id (transaction_id) — implicite dans MongoDB
    # Index sur customer_id pour les lookups
    col.create_index("customer_id")
    col.create_index("date")
    col.create_index([("items.product_id", 1)])
    col.create_index([("items.category", 1)])
    logger.info("[MONGO] Index créés.")

    df = pd.read_csv(clean_path, dtype=str)
    logger.info(f"[MONGO] {len(df):,} documents à insérer.")

    inserted_total = 0
    skipped_total  = 0
    error_total    = 0

    # Bulk insert par lots
    for start in range(0, len(df), BATCH_SIZE):
        batch = df.iloc[start : start + BATCH_SIZE]
        docs  = []
        for _, row in batch.iterrows():
            try:
                docs.append(row_to_document(row))
            except Exception as e:
                logger.warning(f"[MONGO] Erreur transformation tx={row.get('transaction_id', '?')} : {e}")
                error_total += 1

        if not docs:
            continue

        try:
            result = col.insert_many(docs, ordered=False)
            inserted_total += len(result.inserted_ids)
        except errors.BulkWriteError as bwe:
            # Certains documents existaient déjà (upsert-like)
            inserted_total += bwe.details.get("nInserted", 0)
            skipped_total  += len(bwe.details.get("writeErrors", []))
        except Exception as e:
            logger.error(f"[MONGO] Erreur batch [{start}:{start+BATCH_SIZE}] : {e}")
            error_total += len(docs)

        if (start // BATCH_SIZE) % 20 == 0:
            logger.info(f"[MONGO] Progression : {start + len(batch):,}/{len(df):,}")

    client.close()
    logger.info(f"\n[MONGO] ✓ Insertion terminée.")
    logger.info(f"  Insérés   : {inserted_total:,}")
    logger.info(f"  Ignorés   : {skipped_total:,} (déjà présents)")
    logger.info(f"  Erreurs   : {error_total:,}")


if __name__ == "__main__":
    inject()
