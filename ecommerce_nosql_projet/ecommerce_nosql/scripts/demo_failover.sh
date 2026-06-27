#!/bin/bash
# =============================================================================
# DEMO_FAILOVER.SH — Démonstration du basculement automatique MongoDB
# =============================================================================
# Usage : ./demo_failover.sh
#
# Ce script illustre le scénario attendu en soutenance :
#   1. Affiche l'état actuel du Replica Set (qui est PRIMARY)
#   2. Lance une écriture continue en arrière-plan (preuve de disponibilité)
#   3. Coupe le nœud PRIMARY (docker stop)
#   4. Montre l'élection automatique d'un nouveau PRIMARY (~10-15s)
#   5. Montre que les écritures continuent sans interruption manuelle
#   6. Redémarre l'ancien PRIMARY (qui redevient SECONDARY)
# =============================================================================

set -e

echo "════════════════════════════════════════════════════════════"
echo "  DÉMONSTRATION DE HAUTE DISPONIBILITÉ — MongoDB Replica Set"
echo "════════════════════════════════════════════════════════════"
echo ""

echo "── Étape 1 : État actuel du Replica Set ──"
docker exec mongo1 mongosh --quiet --eval "
  rs.status().members.forEach(m => print(m.name + ' -> ' + m.stateStr))
"
echo ""

CURRENT_PRIMARY=$(docker exec mongo1 mongosh --quiet --eval "
  rs.status().members.filter(m => m.stateStr === 'PRIMARY')[0].name
" | tr -d '\r' | cut -d: -f1)

echo "Nœud PRIMARY actuel : $CURRENT_PRIMARY"
echo ""
read -p "Appuyez sur Entrée pour lancer une écriture continue en arrière-plan..."

echo ""
echo "── Étape 2 : Lancement de l'écriture continue (toutes les 1s) ──"
echo "Les documents sont insérés dans ecommerce.failover_test"
(
  i=0
  while true; do
    i=$((i+1))
    docker exec mongo1 mongosh --quiet --eval "
      db.getSiblingDB('ecommerce').failover_test.insertOne({
        seq: $i,
        timestamp: new Date(),
        node: '$CURRENT_PRIMARY'
      })
    " 2>&1 | grep -E "acknowledged|MongoServerSelectionError" || echo "[$i] Écriture en attente (élection en cours)..."
    sleep 1
  done
) &
WRITER_PID=$!

sleep 3
echo ""
echo "── Étape 3 : Coupure du nœud PRIMARY ($CURRENT_PRIMARY) ──"
docker stop "$CURRENT_PRIMARY"
echo "Nœud $CURRENT_PRIMARY arrêté à $(date +%T)"
echo ""

echo "── Étape 4 : Observation de l'élection automatique (~10-15s) ──"
echo "Les écritures ci-dessus continuent dès qu'un nouveau PRIMARY est élu."
sleep 20

echo ""
echo "── Étape 5 : Nouvel état du Replica Set ──"
REMAINING_NODE=$(docker ps --format '{{.Names}}' | grep -E '^mongo[0-9]$' | grep -v "$CURRENT_PRIMARY" | head -1)
docker exec "$REMAINING_NODE" mongosh --quiet --eval "
  rs.status().members.forEach(m => print(m.name + ' -> ' + m.stateStr))
"
echo ""

kill $WRITER_PID 2>/dev/null || true
echo "── Écriture continue arrêtée. Vérification du nombre de documents perdus ──"
docker exec "$REMAINING_NODE" mongosh --quiet --eval "
  print('Documents insérés malgré la coupure : ' +
    db.getSiblingDB('ecommerce').failover_test.countDocuments())
"
echo ""

read -p "Appuyez sur Entrée pour redémarrer $CURRENT_PRIMARY (qui rejoindra le cluster en SECONDARY)..."
docker start "$CURRENT_PRIMARY"
sleep 5
echo ""
echo "── Étape 6 : État final après réintégration ──"
sleep 10
docker exec "$REMAINING_NODE" mongosh --quiet --eval "
  rs.status().members.forEach(m => print(m.name + ' -> ' + m.stateStr))
"

echo ""
echo "════════════════════════════════════════════════════════════"
echo "  DÉMO TERMINÉE"
echo "  Point théorique : MongoDB privilégie la COHÉRENCE (C) sur"
echo "  la disponibilité (A) pendant l'élection — les écritures sont"
echo "  bloquées (pas perdues) durant les ~10-15s sans PRIMARY."
echo "  C'est le choix CP du théorème CAP pour ce composant."
echo "════════════════════════════════════════════════════════════"
