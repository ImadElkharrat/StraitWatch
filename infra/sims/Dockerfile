# Simulators and injectors (port-ops OLTP, late-data injector) — profile "stream"
FROM python:3.12.12-slim
RUN pip install --no-cache-dir psycopg2-binary==2.9.10 Faker==33.1.0 PyYAML==6.0.2 confluent-kafka==2.16.1
WORKDIR /app
COPY simulators /app/simulators
COPY tools /app/tools
COPY config /app/config
ENV STRAITWATCH_ROOT=/app PYTHONUNBUFFERED=1
CMD ["python", "/app/simulators/portops_sim.py", "--rate", "20"]
