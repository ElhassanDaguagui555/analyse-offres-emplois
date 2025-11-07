#!/bin/bash

# Couleurs
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

clear

echo -e "${BLUE}╔════════════════════════════════════════════╗${NC}"
echo -e "${BLUE}║  Big Data Job Pipeline - Monitoring       ║${NC}"
echo -e "${BLUE}╚════════════════════════════════════════════╝${NC}"

while true; do
    clear
    echo -e "${BLUE}╔════════════════════════════════════════════╗${NC}"
    echo -e "${BLUE}║  Big Data Job Pipeline - Monitoring       ║${NC}"
    echo -e "${BLUE}╚════════════════════════════════════════════╝${NC}"
    echo ""
    echo -e "${YELLOW}📊 Service Status${NC}"
    echo "─────────────────────────────────────────────"
    
    # Fonction pour vérifier un service
    check_container() {
        local container=$1
        local status=$(docker inspect -f '{{.State.Status}}' $container 2>/dev/null)
        
        if [ "$status" == "running" ]; then
            echo -e "  ${GREEN}●${NC} $container: ${GREEN}Running${NC}"
        elif [ "$status" == "exited" ]; then
            echo -e "  ${RED}●${NC} $container: ${RED}Exited${NC}"
        else
            echo -e "  ${RED}●${NC} $container: ${RED}Not Found${NC}"
        fi
    }
    
    check_container "zookeeper"
    check_container "kafka"
    check_container "mongodb"
    check_container "spark-master"
    check_container "spark-worker"
    check_container "spark-submit"
    check_container "producer"
    check_container "streamlit"
    
    # Stats MongoDB
    echo ""
    echo -e "${YELLOW}💾 MongoDB Statistics${NC}"
    echo "─────────────────────────────────────────────"
    
    MONGO_COUNT=$(docker exec mongodb mongosh -u root -p rootpassword --quiet --eval "db.getSiblingDB('job_db').job_offers.countDocuments({})" 2>/dev/null)
    
    if [ ! -z "$MONGO_COUNT" ]; then
        echo -e "  Total job offers: ${GREEN}$MONGO_COUNT${NC}"
        
        # Dernière offre
        LAST_JOB=$(docker exec mongodb mongosh -u root -p rootpassword --quiet --eval "db.getSiblingDB('job_db').job_offers.find().sort({scraped_at: -1}).limit(1).pretty()" 2>/dev/null | grep -A1 "title_clean")
        
        if [ ! -z "$LAST_JOB" ]; then
            echo -e "  Latest job scraped: ${BLUE}$(echo $LAST_JOB | cut -d':' -f2 | tr -d ',' | xargs)${NC}"
        fi
    else
        echo -e "  ${RED}Cannot connect to MongoDB${NC}"
    fi
    
    # Stats Kafka
    echo ""
    echo -e "${YELLOW}📨 Kafka Topics${NC}"
    echo "─────────────────────────────────────────────"
    
    KAFKA_TOPICS=$(docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 2>/dev/null)
    
    if [ ! -z "$KAFKA_TOPICS" ]; then
        echo "$KAFKA_TOPICS" | while read topic; do
            if [ ! -z "$topic" ]; then
                echo -e "  ${GREEN}●${NC} $topic"
            fi
        done
    else
        echo -e "  ${RED}Cannot connect to Kafka${NC}"
    fi
    
    # Stats Docker
    echo ""
    echo -e "${YELLOW}🐳 Docker Resources${NC}"
    echo "─────────────────────────────────────────────"
    
    docker stats --no-stream --format "table {{.Container}}\t{{.CPUPerc}}\t{{.MemUsage}}" | grep -E "bigdata|spark" | head -n 8
    
    # Logs récents
    echo ""
    echo -e "${YELLOW}📝 Recent Logs (Producer)${NC}"
    echo "─────────────────────────────────────────────"
    docker logs producer --tail 3 2>/dev/null | sed 's/^/  /'
    
    echo ""
    echo -e "${BLUE}Press Ctrl+C to exit | Refreshing in 10s...${NC}"
    sleep 10
done