"""
=============================================================================
MASTER PIPELINE — Lance toutes les étapes dans l'ordre
=============================================================================
Usage : python run_full_pipeline.py [--skip-clean] [--skip-mongo]
                                    [--skip-neo4j] [--skip-redis]
=============================================================================
"""
import argparse
import logging
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("master_pipeline")


def main():
    parser = argparse.ArgumentParser(description="Pipeline complet NoSQL E-Commerce")
    parser.add_argument("--skip-clean", action="store_true", help="Ignorer le nettoyage CSV")
    parser.add_argument("--skip-mongo", action="store_true", help="Ignorer l'injection MongoDB")
    parser.add_argument("--skip-neo4j", action="store_true", help="Ignorer l'injection Neo4j")
    parser.add_argument("--skip-redis", action="store_true", help="Ignorer l'injection Redis")
    parser.add_argument(
        "--input", default=None,
        help="Chemin vers le fichier CSV brut (défaut : data/ecommerce_raw_transactions_dirty.csv)"
    )
    args = parser.parse_args()

    # ── Étape 1 : Nettoyage ──────────────────────────────────────────────
    if not args.skip_clean:
        logger.info("\n" + "═" * 60)
        logger.info("  ÉTAPE 1/4 — Nettoyage et validation des données")
        logger.info("═" * 60)
        from pipeline_clean import run_pipeline
        kwargs = {"input_path": args.input} if args.input else {}
        stats = run_pipeline(**kwargs)
        logger.info(f"  ✓ {stats['total_clean']:,} transactions propres prêtes.")
    else:
        logger.info("  ÉTAPE 1/4 — Nettoyage ignoré (--skip-clean)")

    # ── Étape 2 : MongoDB ────────────────────────────────────────────────
    if not args.skip_mongo:
        logger.info("\n" + "═" * 60)
        logger.info("  ÉTAPE 2/4 — Injection MongoDB (Replica Set)")
        logger.info("═" * 60)
        from inject_mongodb import inject as inject_mongo
        inject_mongo()
    else:
        logger.info("  ÉTAPE 2/4 — MongoDB ignoré (--skip-mongo)")

    # ── Étape 3 : Neo4j ──────────────────────────────────────────────────
    if not args.skip_neo4j:
        logger.info("\n" + "═" * 60)
        logger.info("  ÉTAPE 3/4 — Injection Neo4j (Graphe)")
        logger.info("═" * 60)
        from inject_neo4j import inject as inject_neo4j
        inject_neo4j()
    else:
        logger.info("  ÉTAPE 3/4 — Neo4j ignoré (--skip-neo4j)")

    # ── Étape 4 : Redis ──────────────────────────────────────────────────
    if not args.skip_redis:
        logger.info("\n" + "═" * 60)
        logger.info("  ÉTAPE 4/4 — Injection Redis (Cache / Temps réel)")
        logger.info("═" * 60)
        from inject_redis import inject as inject_redis
        inject_redis()
    else:
        logger.info("  ÉTAPE 4/4 — Redis ignoré (--skip-redis)")

    logger.info("\n" + "═" * 60)
    logger.info("  ✅ PIPELINE COMPLET TERMINÉ AVEC SUCCÈS")
    logger.info("═" * 60)


if __name__ == "__main__":
    main()
