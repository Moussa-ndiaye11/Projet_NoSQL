"""
=============================================================================
API REST — FastAPI E-Commerce NoSQL
=============================================================================
Endpoints :
  [MongoDB]
  GET  /catalogue/search              → Recherche textuelle + facettes
  GET  /stats/revenue-by-category     → CA par catégorie (30 derniers jours)

  [Neo4j]
  GET  /recommendations/{customer_id} → Recommandations produits (algo graphe)
  GET  /graph/co-purchases/{product_id} → Produits souvent achetés ensemble

  [Redis]
  GET  /top-products                  → Top N produits (Sorted Set)
  GET  /cache/product/{product_id}    → Cache produit
  POST /rate-limit/check              → Rate Limiting par clé API

  [Admin]
  GET  /health                        → Santé des 3 bases
=============================================================================
"""

from fastapi import FastAPI, HTTPException, Query, Header, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, List
import os
from datetime import datetime, timedelta

# ─── Import des drivers ───────────────────────────────────────────────────
from pymongo import MongoClient
from neo4j import GraphDatabase
import redis

# ─── Configuration ────────────────────────────────────────────────────────
MONGO_URI    = os.getenv("MONGO_URI",      "mongodb://mongo1:27017,mongo2:27017,mongo3:27017/?replicaSet=rs0")
NEO4J_URI    = os.getenv("NEO4J_URI",      "bolt://neo4j:7687")
NEO4J_USER   = os.getenv("NEO4J_USER",     "neo4j")
NEO4J_PASS   = os.getenv("NEO4J_PASSWORD", "password123")
REDIS_HOST   = os.getenv("REDIS_HOST",     "redis")
REDIS_PORT   = int(os.getenv("REDIS_PORT", 6379))

# ─── Initialisation des connexions ────────────────────────────────────────
mongo_client  = MongoClient(MONGO_URI)
mongo_db      = mongo_client["ecommerce"]
mongo_col     = mongo_db["transactions"]

neo4j_driver  = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS))

redis_client  = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)

# ─── FastAPI App ──────────────────────────────────────────────────────────
app = FastAPI(
    title="E-Commerce NoSQL API",
    description="API polyglotte : MongoDB + Neo4j + Redis",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ══════════════════════════════════════════════════════════════════════════
#  HEALTH CHECK
# ══════════════════════════════════════════════════════════════════════════
@app.get("/health", tags=["Admin"])
def health_check():
    """Vérifie la connectivité avec MongoDB, Neo4j et Redis."""
    status = {}

    # MongoDB
    try:
        mongo_client.admin.command("ping")
        rs_status = mongo_client.admin.command("replSetGetStatus")
        primary = next(
            (m["name"] for m in rs_status["members"] if m["stateStr"] == "PRIMARY"), "?"
        )
        status["mongodb"] = {"status": "ok", "primary": primary}
    except Exception as e:
        status["mongodb"] = {"status": "error", "detail": str(e)}

    # Neo4j
    try:
        with neo4j_driver.session() as session:
            result = session.run("RETURN 1 AS ok")
            result.single()
        status["neo4j"] = {"status": "ok"}
    except Exception as e:
        status["neo4j"] = {"status": "error", "detail": str(e)}

    # Redis
    try:
        redis_client.ping()
        status["redis"] = {"status": "ok", "top_products_count": redis_client.zcard("top_products")}
    except Exception as e:
        status["redis"] = {"status": "error", "detail": str(e)}

    return status


# ══════════════════════════════════════════════════════════════════════════
#  MONGODB — Catalogue & Agrégations
# ══════════════════════════════════════════════════════════════════════════
@app.get("/catalogue/search", tags=["MongoDB"])
def search_catalogue(
    q: str = Query(..., description="Terme de recherche (ex: catégorie, product_id)"),
    category: Optional[str] = Query(None, description="Filtre par catégorie"),
    min_price: Optional[float] = Query(None, description="Prix minimum"),
    max_price: Optional[float] = Query(None, description="Prix maximum"),
    page: int = Query(1, ge=1),
    limit: int = Query(20, ge=1, le=100),
):
    """
    Recherche dans le catalogue avec facettes.
    Recherche par product_id ou category (MongoDB $regex).
    """
    query = {}
    if q:
        query["$or"] = [
            {"items.product_id":   {"$regex": q, "$options": "i"}},
            {"items.category":     {"$regex": q, "$options": "i"}},
        ]
    if category:
        query["items.category"] = {"$regex": category, "$options": "i"}
    if min_price is not None or max_price is not None:
        price_filter = {}
        if min_price is not None:
            price_filter["$gte"] = min_price
        if max_price is not None:
            price_filter["$lte"] = max_price
        query["items.unit_price"] = price_filter

    skip = (page - 1) * limit
    cursor = mongo_col.find(query, {"_id": 1, "items": 1, "total_amount": 1, "date": 1}) \
                      .skip(skip).limit(limit)

    results = []
    for doc in cursor:
        doc["_id"] = str(doc["_id"])
        results.append(doc)

    total = mongo_col.count_documents(query)

    # Facettes : répartition par catégorie
    facet_pipeline = [
        {"$match": query},
        {"$unwind": "$items"},
        {"$group": {"_id": "$items.category", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
    ]
    facets = list(mongo_col.aggregate(facet_pipeline))

    return {
        "query": q,
        "total": total,
        "page": page,
        "results": results,
        "facets_by_category": [{"category": f["_id"], "count": f["count"]} for f in facets],
    }


@app.get("/stats/revenue-by-category", tags=["MongoDB"])
def revenue_by_category(days: int = Query(30, ge=1, le=365)):
    """
    Chiffre d'affaires par catégorie sur les N derniers jours.
    Utilise le MongoDB Aggregation Pipeline.
    """
    since = (datetime.utcnow() - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S")

    pipeline = [
        # Filtrer par date
        {"$match": {"date": {"$gte": since}}},
        # Dérouler les items
        {"$unwind": "$items"},
        # Grouper par catégorie
        {
            "$group": {
                "_id": "$items.category",
                "total_revenue":    {"$sum": "$items.unit_price"},
                "total_units_sold": {"$sum": "$items.quantity"},
                "transaction_count": {"$sum": 1},
                "avg_price":        {"$avg": "$items.unit_price"},
            }
        },
        {"$sort": {"total_revenue": -1}},
        {
            "$project": {
                "_id": 0,
                "category":          "$_id",
                "total_revenue":     {"$round": ["$total_revenue", 2]},
                "total_units_sold":  1,
                "transaction_count": 1,
                "avg_price":         {"$round": ["$avg_price", 2]},
            }
        },
    ]

    results = list(mongo_col.aggregate(pipeline))
    return {
        "period_days": days,
        "since": since,
        "results": results,
        "total_revenue": sum(r["total_revenue"] for r in results),
    }


# ══════════════════════════════════════════════════════════════════════════
#  NEO4J — Recommandations & Graphe
# ══════════════════════════════════════════════════════════════════════════
@app.get("/recommendations/{customer_id}", tags=["Neo4j"])
def get_recommendations(
    customer_id: str,
    depth: int = Query(2, ge=1, le=3, description="Profondeur du graphe (1 à 3)"),
    limit: int = Query(10, ge=1, le=50),
):
    """
    Recommandations produits basées sur les achats similaires
    (algorithme : clients ayant acheté les mêmes produits → leurs autres achats).
    Profondeur 2 : client → produit en commun → autres clients → leurs produits.
    """
    cypher = """
    MATCH (me:Customer {customer_id: $customer_id})-[:PURCHASED]->(p:Product)
    WITH me, collect(p.product_id) AS my_products

    MATCH (other:Customer)-[:PURCHASED]->(p:Product)
    WHERE p.product_id IN my_products
      AND other.customer_id <> $customer_id

    WITH me, my_products, other, count(p) AS shared_products
    ORDER BY shared_products DESC
    LIMIT 20

    MATCH (other)-[:PURCHASED]->(rec:Product)
    WHERE NOT rec.product_id IN my_products

    RETURN
        rec.product_id   AS product_id,
        rec.category     AS category,
        count(DISTINCT other) AS recommended_by,
        sum(shared_products)  AS relevance_score
    ORDER BY relevance_score DESC
    LIMIT $limit
    """

    try:
        with neo4j_driver.session() as session:
            result = session.run(cypher, customer_id=customer_id, limit=limit)
            recommendations = [
                {
                    "product_id":       r["product_id"],
                    "category":         r["category"],
                    "recommended_by":   r["recommended_by"],
                    "relevance_score":  r["relevance_score"],
                }
                for r in result
            ]

        if not recommendations:
            raise HTTPException(
                status_code=404,
                detail=f"Client '{customer_id}' introuvable ou aucune recommandation disponible."
            )

        return {
            "customer_id":     customer_id,
            "recommendations": recommendations,
            "count":           len(recommendations),
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/graph/co-purchases/{product_id}", tags=["Neo4j"])
def get_co_purchases(product_id: str, limit: int = Query(5, ge=1, le=20)):
    """
    Produits fréquemment achetés ensemble (pattern 'Pack d'achats').
    Ex : PROD-101 (Smartphone) → PROD-102 (Coque) + PROD-103 (Écouteurs).
    """
    cypher = """
    MATCH (:Customer)-[:PURCHASED]->(target:Product {product_id: $product_id})
    WITH collect(DISTINCT target) AS targets

    MATCH (c:Customer)-[:PURCHASED]->(target)
    WHERE target.product_id = $product_id

    MATCH (c)-[:PURCHASED]->(companion:Product)
    WHERE companion.product_id <> $product_id

    RETURN
        companion.product_id AS product_id,
        companion.category   AS category,
        count(DISTINCT c)    AS co_buyers
    ORDER BY co_buyers DESC
    LIMIT $limit
    """
    try:
        with neo4j_driver.session() as session:
            result = session.run(cypher, product_id=product_id, limit=limit)
            co_purchases = [
                {
                    "product_id": r["product_id"],
                    "category":   r["category"],
                    "co_buyers":  r["co_buyers"],
                }
                for r in result
            ]
        return {
            "product_id":   product_id,
            "co_purchases": co_purchases,
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ══════════════════════════════════════════════════════════════════════════
#  REDIS — Top Produits + Cache + Rate Limiting
# ══════════════════════════════════════════════════════════════════════════
@app.get("/top-products", tags=["Redis"])
def get_top_products(n: int = Query(10, ge=1, le=100)):
    """Top N produits les plus vendus (Sorted Set Redis)."""
    top = redis_client.zrevrange("top_products", 0, n - 1, withscores=True)
    return {
        "top_products": [
            {"rank": i + 1, "product_id": pid, "units_sold": int(score)}
            for i, (pid, score) in enumerate(top)
        ]
    }


@app.get("/cache/product/{product_id}", tags=["Redis"])
def get_cached_product(product_id: str):
    """
    Récupère les infos d'un produit depuis le cache Redis.
    Si absent, requête MongoDB et mise en cache (TTL 5 min).
    """
    cache_key = f"cache:product:{product_id}"
    import json

    cached = redis_client.get(cache_key)
    if cached:
        return {"source": "cache", "data": json.loads(cached)}

    # Cache miss → requête MongoDB
    doc = mongo_col.find_one(
        {"items.product_id": product_id},
        {"items.$": 1, "_id": 0}
    )
    if not doc or not doc.get("items"):
        raise HTTPException(status_code=404, detail=f"Produit '{product_id}' introuvable.")

    item = doc["items"][0]
    # Mise en cache 5 minutes
    redis_client.setex(cache_key, 300, json.dumps(item))
    return {"source": "mongodb", "data": item}


class RateLimitRequest(BaseModel):
    api_key:      str
    max_requests: int = 100
    window_seconds: int = 60


@app.post("/rate-limit/check", tags=["Redis"])
def check_rate_limit(body: RateLimitRequest):
    """
    Rate Limiting par clé API.
    Utilise INCR + EXPIRE pour compter les requêtes dans une fenêtre glissante.
    """
    key = f"ratelimit:{body.api_key}"
    current = redis_client.incr(key)

    if current == 1:
        # Première requête dans la fenêtre → définir l'expiration
        redis_client.expire(key, body.window_seconds)

    ttl = redis_client.ttl(key)
    allowed = current <= body.max_requests

    if not allowed:
        raise HTTPException(
            status_code=429,
            detail={
                "error": "Rate limit exceeded",
                "api_key": body.api_key,
                "requests_made": current,
                "max_requests": body.max_requests,
                "retry_after_seconds": ttl,
            }
        )

    return {
        "allowed":          True,
        "requests_made":    current,
        "max_requests":     body.max_requests,
        "remaining":        body.max_requests - current,
        "reset_in_seconds": ttl,
    }


# ─── Lancement ────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, reload=True)
