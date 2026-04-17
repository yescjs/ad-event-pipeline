#!/bin/bash
echo "=== Container status ==="
docker compose -f docker/docker-compose.yml ps

echo ""
echo "=== Kafka topics ==="
docker compose -f docker/docker-compose.yml exec kafka kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null || echo "Kafka not ready"

echo ""
echo "=== ClickHouse ping ==="
curl -s http://localhost:8123/ping || echo "ClickHouse not ready"

echo ""
echo "=== MariaDB ==="
docker compose -f docker/docker-compose.yml exec mariadb mariadb -u ad_user -pad_pass ad_meta -e "SELECT 'MariaDB OK'" 2>/dev/null || echo "MariaDB not ready"

echo ""
echo "=== Prometheus ==="
curl -s http://localhost:9090/-/ready || echo "Prometheus not ready"

echo ""
echo "=== Grafana ==="
curl -s http://localhost:3000/api/health | head -c 100 || echo "Grafana not ready"
echo ""
