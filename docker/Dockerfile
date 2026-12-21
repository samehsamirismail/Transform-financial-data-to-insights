FROM python:3.12.15-slim-bookworm

# Spark 4 needs Java 17 or later.
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --create-home --uid 1000 app

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY finpipe ./finpipe
COPY sql ./sql
COPY dashboard ./dashboard
COPY .streamlit ./.streamlit
RUN mkdir -p /data/source /data/lake && chown -R app:app /data

USER app
# Download the S3 and JDBC jars at build time so containers start offline and fast.
RUN LAKE_ROOT=s3a://warmup python -c "from finpipe.config import Settings; from finpipe.spark import build_spark; build_spark(Settings()).stop()"

ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "finpipe.cli"]
CMD ["run"]
