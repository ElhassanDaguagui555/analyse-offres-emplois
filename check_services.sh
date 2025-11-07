#!/bin/bash

# Couleurs
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

echo -e "${YELLOW}🔍 Checking Big Data Pipeline Services${NC}"
echo "========================================"

# Fonction de vérification des logs
check_logs() {
    local service=$1
    echo -e "\n${YELLOW}📋 Last logs from $service:${NC}"
    docker compose logs --tail 10 $service 2>/dev/null || echo -e "${RED}Service not found${NC}"
}

# Vérifier le statut des containers
echo -e "\n${YELLOW}1. Container Status:${NC}"
docker compose ps

# Vérifier Producer
echo -e "\n${YELLOW}2. Producer Status:${NC}"
if docker inspect producer >/dev/null 2>&1; then
    STATUS=$(docker inspect -f '{{.State.Status}}' producer)
    if [ "$STATUS" == "running" ]; then
        echo -e "${GREEN}✓ Producer is running${NC}"
        check_logs producer
    else
        echo -e "${RED}✗ Producer is not running (Status: $STATUS)${NC}"
        check_logs producer
    fi
else
    echo -e "${RED}✗ Producer container not found${NC}"
fi

# Vérifier Spark
echo -e "\n${YELLOW}3. Spark Services:${NC}"
for service in spark-master spark-worker spark-submit; do
    if docker inspect $service >/dev/null 2>&1; then
        STATUS=$(docker inspect -f '{{.State.Status}}' $service)
        if [ "$STATUS" == "running" ]; then
            echo -e "${GREEN}✓ $service is running${NC}"
        else
            echo -e "${RED}✗ $service status: $STATUS${NC}"
            check_logs $service
        fi
    else
        echo -e "${RED}✗ $service not found${NC}"
    fi
done

# Vérifier Kafka
echo -e "\n${YELLOW}4. Kafka Topics:${NC}"
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 2>/dev/null || echo -e "${RED}Cannot connect to Kafka${NC}"

# Vérifier MongoDB
echo -e "\n${YELLOW}5. MongoDB Data:${NC}"
MONGO_COUNT=$(docker exec mongodb mongosh -u root -p rootpassword --quiet --eval "db.getSiblingDB('job_db').job_offers.countDocuments({})" 2>/dev/null)
if [ ! -z "$MONGO_COUNT" ]; then
    echo -e "${GREEN}✓ MongoDB has $MONGO_COUNT documents${NC}"
else
    echo -e "${RED}✗ Cannot query MongoDB${NC}"
fi

# Recommandations
echo -e "\n${YELLOW}6. Recommendations:${NC}"
if docker inspect producer >/dev/null 2>&1; then
    if docker logs producer 2>&1 | grep -q "Error\|error\|ERROR"; then
        echo -e "${RED}⚠ Producer has errors - check: docker compose logs producer${NC}"
    fi
fi

if docker inspect spark-submit >/dev/null 2>&1; then
    RESTART_COUNT=$(docker inspect -f '{{.RestartCount}}' spark-submit)
    if [ "$RESTART_COUNT" -gt 0 ]; then
        echo -e "${RED}⚠ Spark-submit has restarted $RESTART_COUNT times - check: docker compose logs spark-submit${NC}"
    fi
fi

echo -e "\n${GREEN}✅ Diagnostic complete${NC}"