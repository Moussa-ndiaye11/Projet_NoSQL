# 🛒 Projet BD NoSQL — E-Commerce Polyglotte

> Architecture **MongoDB + Neo4j + Redis** avec pipeline de nettoyage, ingestion bulk et API REST.

---

## 📁 Structure du projet

```
ecommerce_nosql/
├── data/
│   ├── ecommerce_raw_transactions_dirty.csv   ← fichier brut (à placer ici)
│   ├── clean_transactions.csv                 ← généré par le pipeline
│   └── clean_transactions_with_customer.csv   ← généré par le pipeline
├── logs/
│   └── errors.log                             ← lignes rejetées avec raison
├── scripts/
│   ├── pipeline_clean.py                      ← nettoyage & validation
│   ├── inject_mongodb.py                      ← injection MongoDB (bulk)
│   ├── inject_neo4j.py                        ← injection Neo4j (MERGE)
│   ├── inject_redis.py                        ← injection Redis (pipeline)
│   └── run_full_pipeline.py                   ← orchestrateur complet
├── api/
│   └── main.py                                ← API FastAPI
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── README.md
```

---

## ⚡ Démarrage rapide

### 1. Prérequis

```bash
docker --version        # >= 24.x
docker compose version  # >= 2.x
python --version        # >= 3.10
```

### 2. Placer le fichier CSV brut

```bash
cp ecommerce_raw_transactions_dirty.csv data/
```

### 3. Lancer l'infrastructure

```bash
docker compose up -d
# Attendre ~30 secondes que le Replica Set MongoDB s'initialise
docker compose logs mongo-init   # Vérifier l'init du RS
```

### 4. Installer les dépendances Python

```bash
pip install -r requirements.txt
```

### 5. Lancer le pipeline complet

```bash
cd scripts
python run_full_pipeline.py
```

### 6. Accéder à l'API

```
http://localhost:8000/docs        ← Swagger UI interactif
http://localhost:8000/health      ← Santé des 3 bases
```

---

## 🧹 Pipeline de nettoyage — Anomalies traitées

| Anomalie | Volume estimé | Traitement |
|---|---|---|
| Doublons stricts | ~1 500 lignes | Supprimés (`drop_duplicates`) |
| `unit_price` avec suffixe " CFA" | ~1 060 lignes | Nettoyés (suppression du suffixe) |
| `unit_price` négatif | ~1 024 lignes | Rejetés → `errors.log` |
| `transaction_date` format slash (`YYYY/MM/DD`) | ~976 lignes | Corrigés → ISO 8601 |
| `transaction_date` complètement invalide | ~1 035 lignes | Rejetés → `errors.log` |
| `quantity` ≤ 0 | ~2 058 lignes | Rejetés → `errors.log` |
| `customer_id` manquant | Variable | Gardés MongoDB, exclus Neo4j/Redis |

**Exports produits :**
- `clean_transactions.csv` → toutes les transactions valides (MongoDB)
- `clean_transactions_with_customer.csv` → uniquement celles avec `customer_id` (Neo4j + Redis)

---

## 🗄️ Modèles de données

### MongoDB — Document imbriqué

```json
{
  "_id": "TX-2026000123",
  "customer_id": "CUST-45892",
  "date": "2025-03-12T14:22:01",
  "is_guest": false,
  "items": [
    {
      "product_id": "PROD-10042",
      "category": "Électronique",
      "quantity": 2,
      "unit_price": 149.99
    }
  ],
  "total_amount": 299.98
}
```

**Index :** `customer_id`, `date`, `items.product_id`, `items.category`

---

### Neo4j — Graphe de relations

```
(:Customer {customer_id})
    -[:PURCHASED {date, quantity, unit_price, transaction_id}]->
(:Product {product_id, category})
```

**Contraintes d'unicité :** `Customer.customer_id`, `Product.product_id`

---

### Redis — Structures de données

| Clé | Type | Usage |
|---|---|---|
| `top_products` | Sorted Set | Score = nb unités vendues |
| `sales_by_category` | Sorted Set | Score = nb unités par catégorie |
| `session:<customer_id>` | Hash + TTL | Session active (30 min) |
| `cache:product:<id>` | String + TTL | Cache produit (5 min) |
| `ratelimit:<api_key>` | String + TTL | Rate limiting glissant |

---

## 🌐 Endpoints API

### MongoDB
| Méthode | Route | Description |
|---|---|---|
| `GET` | `/catalogue/search?q=...` | Recherche + facettes par catégorie |
| `GET` | `/stats/revenue-by-category?days=30` | CA par catégorie (pipeline agrégation) |

### Neo4j
| Méthode | Route | Description |
|---|---|---|
| `GET` | `/recommendations/{customer_id}` | Recommandations produits (graphe) |
| `GET` | `/graph/co-purchases/{product_id}` | Produits souvent achetés ensemble |

### Redis
| Méthode | Route | Description |
|---|---|---|
| `GET` | `/top-products?n=10` | Top N produits (Sorted Set) |
| `GET` | `/cache/product/{product_id}` | Cache-aside pattern |
| `POST` | `/rate-limit/check` | Rate limiting par clé API |

### Admin
| Méthode | Route | Description |
|---|---|---|
| `GET` | `/health` | Santé des 3 bases |

---

## 🐳 Infrastructure Docker

```
                    ┌─────────────────────────────────────┐
                    │         nosql_net (bridge)           │
                    │                                      │
    ┌───────────┐   │  ┌────────┐ ┌────────┐ ┌────────┐  │
    │  FastAPI  │───┼─▶│ mongo1 │ │ mongo2 │ │ mongo3 │  │
    │ :8000     │   │  │PRIMARY │ │SECONDARY│ │SECONDARY│  │
    │           │   │  └────────┘ └────────┘ └────────┘  │
    │           │   │       └──────── rs0 ────────┘       │
    │           │   │                                      │
    │           │───┼─▶ Neo4j :7687 (Bolt) :7474 (HTTP)   │
    │           │   │                                      │
    │           │───┼─▶ Redis :6379 (AOF + RDB)            │
    └───────────┘   │                                      │
                    └─────────────────────────────────────┘
```

**MongoDB Replica Set :**
- `mongo1` : PRIMARY (priority 2)
- `mongo2` : SECONDARY (priority 1)
- `mongo3` : SECONDARY (priority 1)
- Failover automatique si le PRIMARY tombe

**Redis Persistance :**
- AOF (`appendfsync everysec`) : durabilité max 1 seconde
- RDB snapshots : 900s/1 write, 300s/10 writes, 60s/10000 writes
- `maxmemory-policy allkeys-lru` : éviction LRU automatique

---

## 🧪 Tests rapides (curl)

```bash
# Santé des bases
curl http://localhost:8000/health

# Recherche catalogue
curl "http://localhost:8000/catalogue/search?q=Électronique&limit=5"

# CA par catégorie (30 derniers jours)
curl "http://localhost:8000/stats/revenue-by-category?days=30"

# Recommandations pour un client
curl "http://localhost:8000/recommendations/CUST-00001"

# Top 10 produits
curl "http://localhost:8000/top-products?n=10"

# Rate limiting
curl -X POST http://localhost:8000/rate-limit/check \
  -H "Content-Type: application/json" \
  -d '{"api_key": "test-key-abc", "max_requests": 5, "window_seconds": 60}'
```

---

## 🔧 Commandes utiles

```bash
# Arrêter l'infrastructure
docker compose down

# Arrêter ET supprimer les volumes (reset complet)
docker compose down -v

# Logs en temps réel
docker compose logs -f api
docker compose logs -f mongo1

# Connexion MongoDB shell
docker exec -it mongo1 mongosh --eval "rs.status()"

# Connexion Redis CLI
docker exec -it redis redis-cli ZREVRANGE top_products 0 9 WITHSCORES

# Relancer seulement le pipeline de nettoyage
cd scripts && python pipeline_clean.py

# Relancer seulement l'injection Redis
cd scripts && python run_full_pipeline.py --skip-clean --skip-mongo --skip-neo4j
```

---

## 👥 Auteurs

Projet réalisé dans le cadre du cours **Bases de Données NoSQL** — 2025/2026
