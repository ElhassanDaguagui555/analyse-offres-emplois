#!/bin/bash

echo "🚀 Starting Big Data Job Pipeline..."
echo "=================================="

# Couleurs
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Fonction de vérification
check_service() {
    local service=$1
    local port=$2
    echo -n "Checking $service on port $port... "
    
    for i in {1..30}; do
        if nc -z localhost $port 2>/dev/null; then
            echo -e "${GREEN}✓${NC}"
            return 0
        fi
        sleep 2
    done
    
    echo -e "${RED}✗${NC}"
    return 1
}

# Arrêter les containers existants
echo -e "\n${YELLOW}1. Stopping existing containers...${NC}"
docker compose down

# Nettoyer les volumes si demandé
if [ "$1" == "--clean" ]; then
    echo -e "${YELLOW}Cleaning volumes...${NC}"
    docker compose down -v
    rm -rf spark-ivy-cache
fi

# Créer les répertoires nécessaires
echo -e "\n${YELLOW}2. Creating directories...${NC}"
mkdir -p spark-ivy-cache
mkdir -p spark_streaming
mkdir -p producer
mkdir -p streamlit_app

# Construire les images
echo -e "\n${YELLOW}3. Building Docker images...${NC}"
docker compose build

# Démarrer les services
echo -e "\n${YELLOW}4. Starting services...${NC}"
docker compose up -d

# Attendre que les services démarrent
echo -e "\n${YELLOW}5. Waiting for services to be ready...${NC}"

sleep 10

check_service "Zookeeper" 2181
check_service "Kafka" 9092
check_service "MongoDB" 27017
check_service "Spark Master" 8080
check_service "Streamlit" 8501

# Afficher les logs
echo -e "\n${YELLOW}6. Service Status:${NC}"
docker compose ps

# Créer le topic Kafka si nécessaire
echo -e "\n${YELLOW}7. Creating Kafka topic...${NC}"
docker exec kafka kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic job_offers \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists 2>/dev/null

# Vérifier les topics
echo -e "\n${YELLOW}Topics available:${NC}"
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Afficher les URLs
echo -e "\n${GREEN}✅ Pipeline is ready!${NC}"
echo -e "\n${YELLOW}Access URLs:${NC}"
echo "  📊 Streamlit Dashboard: http://localhost:8501"
echo "  🔥 Spark Master UI:     http://localhost:8080"
echo "  💾 MongoDB:             mongodb://localhost:27017"
echo ""
echo -e "${YELLOW}Useful commands:${NC}"
echo "  View logs:        docker compose logs -f [service]"
echo "  Stop all:         docker compose down"
echo "  Restart service:  docker compose restart [service]"
echo ""
echo -e "${YELLOW}Services:${NC}"
echo "  - zookeeper"
echo "  - kafka"
echo "  - mongodb"
echo "  - spark-master"
echo "  - spark-worker"
echo "  - spark-submit"
echo "  - producer"
echo "  - streamlit"
echo ""