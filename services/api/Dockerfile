FROM mirror.gcr.io/library/python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY services/api/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY services/api/app ./app
COPY shared_runtime ./shared_runtime
EXPOSE 4000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "4000"]
