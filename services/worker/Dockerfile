FROM mirror.gcr.io/library/python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY services/worker/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY services/worker/app ./app
COPY shared_runtime ./shared_runtime
# Restricts checkpoint deserialization to known-safe types -- defense in
# depth in case the Postgres checkpoint store is ever compromised.
ENV LANGGRAPH_STRICT_MSGPACK=true
CMD ["python", "-m", "app.main"]
