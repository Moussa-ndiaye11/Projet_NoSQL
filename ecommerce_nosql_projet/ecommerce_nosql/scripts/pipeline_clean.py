"""
=============================================================================
PIPELINE DE NETTOYAGE — ecommerce_raw_transactions_dirty.csv
=============================================================================
Anomalies traitées :
  1. Doublons stricts (~1 500 lignes)
  2. customer_id manquant  → conservé MongoDB, écarté Neo4j
  3. quantity <= 0          → rejeté (retours mal encodés)
  4. unit_price négatif     → rejeté
  5. unit_price avec " CFA" → nettoyé (suppression du suffixe)
  6. Dates format slash (YYYY/MM/DD) → corrigées
  7. Dates complètement invalides    → rejetées → errors.log
=============================================================================
"""

import pandas as pd
import numpy as np
import logging
import os
from datetime import datetime

# ─── Configuration des chemins ─────────────────────────────────────────────
BASE_DIR     = os.path.dirname(os.path.abspath(__file__))
DATA_DIR     = os.path.join(BASE_DIR, "..", "data")
LOG_DIR      = os.path.join(BASE_DIR, "..", "logs")

INPUT_FILE   = os.path.join(DATA_DIR, "ecommerce_raw_transactions_dirty.csv")
CLEAN_FILE   = os.path.join(DATA_DIR, "clean_transactions.csv")
NOEUD_FILE   = os.path.join(DATA_DIR, "clean_transactions_with_customer.csv")
ERROR_LOG    = os.path.join(LOG_DIR,  "errors.log")

os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(LOG_DIR,  exist_ok=True)

# ─── Logger ────────────────────────────────────────────────────────────────
logging.basicConfig(
    filename=ERROR_LOG,
    filemode="w",
    level=logging.WARNING,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("pipeline_clean")

# Affichage console
console = logging.StreamHandler()
console.setLevel(logging.INFO)
console.setFormatter(logging.Formatter("%(message)s"))
logging.getLogger().addHandler(console)


def load_raw(path: str) -> pd.DataFrame:
    """Chargement brut — tout en str pour éviter les erreurs de type."""
    logging.info(f"[LOAD] Lecture du fichier : {path}")
    df = pd.read_csv(path, dtype=str)
    logging.info(f"[LOAD] {len(df):,} lignes chargées.")
    return df


def remove_duplicates(df: pd.DataFrame) -> pd.DataFrame:
    """Étape 1 — Suppression des doublons stricts."""
    before = len(df)
    df = df.drop_duplicates()
    removed = before - len(df)
    logging.info(f"[DEDUP] {removed:,} doublons stricts supprimés → {len(df):,} lignes restantes.")
    return df


def clean_unit_price(df: pd.DataFrame) -> pd.DataFrame:
    """
    Étape 2 — Nettoyage de unit_price :
      - Suppression du suffixe " CFA"
      - Conversion en float
      - Rejet si négatif ou non-numérique
    """
    # Supprimer le suffixe " CFA"
    df["unit_price"] = df["unit_price"].str.replace(r"\s*CFA\s*", "", regex=True).str.strip()

    # Conversion numérique
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")

    # Lignes avec prix non-parsable
    mask_nan_price = df["unit_price"].isna()
    if mask_nan_price.sum() > 0:
        for _, row in df[mask_nan_price].iterrows():
            logger.warning(f"PRIX_INVALIDE | tx={row['transaction_id']} | unit_price={row['unit_price']}")
        df = df[~mask_nan_price]
        logging.info(f"[PRICE] {mask_nan_price.sum()} lignes rejetées (prix non-parsable).")

    # Rejet des prix négatifs
    mask_neg = df["unit_price"] < 0
    if mask_neg.sum() > 0:
        for _, row in df[mask_neg].iterrows():
            logger.warning(f"PRIX_NEGATIF | tx={row['transaction_id']} | unit_price={row['unit_price']}")
        logging.info(f"[PRICE] {mask_neg.sum()} lignes rejetées (prix négatif).")
        df = df[~mask_neg]

    logging.info(f"[PRICE] Nettoyage terminé → {len(df):,} lignes valides.")
    return df


def clean_dates(df: pd.DataFrame) -> pd.DataFrame:
    """
    Étape 3 — Nettoyage de transaction_date :
      - Format slash (YYYY/MM/DD HH:MM:SS) → converti en ISO
      - Dates complètement invalides → rejetées + loggées
    """
    # Tentative 1 : format ISO standard
    df["transaction_date"] = df["transaction_date"].str.strip()
    parsed = pd.to_datetime(df["transaction_date"], errors="coerce", format="%Y-%m-%dT%H:%M:%S")

    # Tentative 2 : format slash pour les NaT restants
    mask_slash = parsed.isna() & df["transaction_date"].str.contains("/", na=False)
    if mask_slash.sum() > 0:
        parsed.loc[mask_slash] = pd.to_datetime(
            df.loc[mask_slash, "transaction_date"],
            errors="coerce",
            format="%Y/%m/%d %H:%M:%S",
        )
        logging.info(f"[DATE] {mask_slash.sum()} dates au format slash corrigées.")

    # Lignes restantes invalides
    mask_bad = parsed.isna()
    if mask_bad.sum() > 0:
        for _, row in df[mask_bad].iterrows():
            logger.warning(
                f"DATE_INVALIDE | tx={row['transaction_id']} | date={row['transaction_date']}"
            )
        logging.info(f"[DATE] {mask_bad.sum()} lignes rejetées (date invalide) → {ERROR_LOG}")
        df = df[~mask_bad].copy()
        parsed = parsed[~mask_bad]

    df["transaction_date"] = parsed.dt.strftime("%Y-%m-%dT%H:%M:%S")
    logging.info(f"[DATE] Nettoyage terminé → {len(df):,} lignes valides.")
    return df


def clean_quantity(df: pd.DataFrame) -> pd.DataFrame:
    """Étape 4 — Rejet des quantités <= 0 (retours mal encodés)."""
    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")

    mask_bad = df["quantity"].isna() | (df["quantity"] <= 0)
    if mask_bad.sum() > 0:
        for _, row in df[mask_bad].iterrows():
            logger.warning(
                f"QUANTITE_INVALIDE | tx={row['transaction_id']} | quantity={row['quantity']}"
            )
        logging.info(f"[QTY] {mask_bad.sum()} lignes rejetées (quantité <= 0 ou nulle).")
        df = df[~mask_bad]

    df["quantity"] = df["quantity"].astype(int)
    return df


def recalculate_total(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """
    Étape 5 — Recalcul du total_amount pour s'assurer de la cohérence.

    CORRECTION : la fonction retourne désormais aussi le nombre d'écarts
    détectés (discrepancies), pour qu'il soit visible dans les stats
    finales au lieu d'être calculé puis jeté silencieusement.
    """
    df["total_amount"] = pd.to_numeric(df["total_amount"], errors="coerce")
    df["total_amount_calc"] = df["quantity"] * df["unit_price"]

    discrepancies = int(
        (~np.isclose(df["total_amount"].fillna(-1), df["total_amount_calc"], rtol=0.01)).sum()
    )
    if discrepancies > 0:
        logging.info(f"[TOTAL] {discrepancies} totaux recalculés (écart > 1%).")

    df["total_amount"] = df["total_amount_calc"].round(2)
    df.drop(columns=["total_amount_calc"], inplace=True)
    return df, discrepancies


def flag_guest_orders(df: pd.DataFrame) -> pd.DataFrame:
    """
    Étape 6 — Identification des commandes invités (customer_id manquant).
    Ces lignes :
      - sont CONSERVÉES dans MongoDB (pour le CA global)
      - sont EXCLUES de Neo4j (impossible de lier un client inexistant)
    On ajoute un flag booléen 'has_customer'.
    """
    df["has_customer"] = df["customer_id"].notna() & (df["customer_id"].str.strip() != "")
    guest_count = (~df["has_customer"]).sum()
    logging.info(
        f"[GUEST] {guest_count:,} commandes sans customer_id (gardées MongoDB, exclues Neo4j)."
    )
    return df


def run_pipeline(input_path: str = INPUT_FILE) -> dict:
    """Pipeline complet. Retourne un dict de stats."""
    start = datetime.now()
    logging.info("=" * 60)
    logging.info("  PIPELINE DE NETTOYAGE — DÉMARRAGE")
    logging.info("=" * 60)

    df = load_raw(input_path)
    total_raw = len(df)

    df = remove_duplicates(df)
    df = clean_unit_price(df)
    df = clean_dates(df)
    df = clean_quantity(df)
    df, total_amount_discrepancies = recalculate_total(df)
    df = flag_guest_orders(df)

    # Export 1 : toutes les transactions valides (MongoDB)
    df.to_csv(CLEAN_FILE, index=False)
    logging.info(f"\n[EXPORT] clean_transactions.csv → {len(df):,} lignes")

    # Export 2 : uniquement celles avec customer_id (Neo4j + Redis)
    df_with_customer = df[df["has_customer"]].copy()
    df_with_customer.to_csv(NOEUD_FILE, index=False)
    logging.info(f"[EXPORT] clean_transactions_with_customer.csv → {len(df_with_customer):,} lignes")

    elapsed = (datetime.now() - start).total_seconds()
    stats = {
        "total_raw":                  total_raw,
        "total_clean":                len(df),
        "total_with_customer":        len(df_with_customer),
        "rejected":                   total_raw - len(df),
        "guest_orders":               int((~df["has_customer"]).sum()),
        "total_amount_discrepancies": total_amount_discrepancies,
        "duration_seconds":           round(elapsed, 2),
    }

    logging.info("\n" + "=" * 60)
    logging.info("  RÉSUMÉ FINAL")
    logging.info("=" * 60)
    for k, v in stats.items():
        logging.info(f"  {k:<30}: {v:,}" if isinstance(v, int) else f"  {k:<30}: {v}")
    logging.info(f"\n  Erreurs détaillées : {ERROR_LOG}")
    logging.info("=" * 60)
    return stats


if __name__ == "__main__":
    run_pipeline()