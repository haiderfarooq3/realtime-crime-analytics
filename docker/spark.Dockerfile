# Optional custom Spark image with extra Python deps installed into the Spark workers.
# Used when spark/run_batch.py needs kafka-python, pymongo, psycopg2-binary, or pyyaml
# available inside the executor JVM process (PySpark UDFs / foreachBatch writers).
FROM bitnamilegacy/spark:3.5
USER root
RUN pip install --no-cache-dir kafka-python pymongo psycopg2-binary pyyaml pandas
USER 1001
