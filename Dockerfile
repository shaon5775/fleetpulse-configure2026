FROM python:3.11-slim
WORKDIR /app
# The Condense build network cannot reach PyPI, so the Kafka client wheel is shipped in the repo (official PyPI file, sha256 15af5ae7...29bb)
# and installed offline. Locally you can also just run: pip install -r requirements.txt
COPY confluent_kafka-2.6.1-cp311-cp311-manylinux_2_28_x86_64.whl /wheels/
RUN pip install --no-cache-dir --no-index --find-links=/wheels confluent-kafka==2.6.1
COPY fleetpulse.py main.py dashboard.html test_fleetpulse.py ./
RUN python test_fleetpulse.py
ENV PYTHONUNBUFFERED=1 PORT=8080
EXPOSE 8080
CMD ["python", "main.py"]
