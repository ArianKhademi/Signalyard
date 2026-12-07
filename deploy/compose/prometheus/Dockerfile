# Build context: deploy/
FROM prom/prometheus:v3.16.0
COPY compose/prometheus/prometheus.yml /etc/prometheus/prometheus.yml
COPY alerts/*.yaml /etc/prometheus/rules/
