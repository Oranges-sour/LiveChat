FROM m.daocloud.io/docker.io/python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir kafka-python==2.0.2;pip install --no-cache-dir pymysql;
COPY producer.py /app/producer.py
CMD ["python", "/app/producer.py"]
