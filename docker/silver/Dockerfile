# Réutiliser le runtime Java, Spark et Python de l'image du cluster.
FROM apache/spark:3.5.1

# Installer uniquement les roues du calendrier dans un dossier propre au driver.
USER root
COPY requirements-silver.txt /tmp/requirements-silver.txt
RUN python3 -c "import sys; assert sys.version_info[:2] == (3, 8), sys.version" \
    && python3 -m pip install --no-cache-dir --only-binary=:all: \
        --target /opt/silver-python -r /tmp/requirements-silver.txt

# Rendre accessibles les scripts et le PySpark embarqué, y compris pour unittest.
ENV PYTHONPATH=/app:/opt/silver-python:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TZ=UTC
# Garder les fichiers temporaires Spark dans le système de fichiers du conteneur.
WORKDIR /tmp
USER spark
