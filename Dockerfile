FROM python:3.12-slim-trixie
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-21-jre-headless ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY flow ./flow
COPY web ./web
RUN python -m flow.jars && useradd --create-home --uid 10001 dataflow && mkdir work && chown dataflow work
USER dataflow
ENV SPARK_LOCAL_IP=127.0.0.1 OPENBLAS_NUM_THREADS=1
CMD ["python","-m","flow"]
