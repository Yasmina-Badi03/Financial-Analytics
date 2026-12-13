# Utiliser la même version de Python que l'environnement EDA.
FROM python:3.11.9-slim

WORKDIR /app

# Rendre les journaux disponibles immédiatement et éviter les fichiers .pyc.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

# Installer le client avant de monter le code, à partir de wheels uniquement.
COPY requirements.txt .
RUN pip install --no-cache-dir --only-binary=:all: -r requirements.txt

CMD ["python", "--version"]
