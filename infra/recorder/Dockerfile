FROM python:3.12.12-slim
RUN pip install --no-cache-dir websockets==15.0.1 PyYAML==6.0.2
WORKDIR /app
COPY tools/record_ais.py /app/tools/record_ais.py
ENV STRAITWATCH_ROOT=/app PYTHONUNBUFFERED=1
CMD ["python", "/app/tools/record_ais.py", "--out", "/app/data/recordings"]
