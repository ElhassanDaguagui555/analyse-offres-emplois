FROM bitnami/spark:3.5.1

USER root

# Installer Python et pip
RUN apt-get update && apt-get install -y \
    python3-pip \
    && rm -rf /var/lib/apt/lists/*

# Créer le répertoire de travail
WORKDIR /opt/spark/work-dir

# Copier requirements et installer les dépendances Python
COPY requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

# Copier le script de traitement
COPY main.py .

# Créer le répertoire pour les checkpoints
RUN mkdir -p /tmp/spark_checkpoints && chmod -R 777 /tmp/spark_checkpoints

# Télécharger les JARs nécessaires
RUN mkdir -p /opt/spark/jars && \
    wget -P /opt/spark/jars \
    https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar \
    https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar \
    https://repo1.maven.org/maven2/org/mongodb/spark/mongo-spark-connector_2.12/10.2.0/mongo-spark-connector_2.12-10.2.0.jar \
    https://repo1.maven.org/maven2/org/mongodb/mongodb-driver-sync/4.10.2/mongodb-driver-sync-4.10.2.jar \
    https://repo1.maven.org/maven2/org/mongodb/bson/4.10.2/bson-4.10.2.jar \
    https://repo1.maven.org/maven2/org/mongodb/mongodb-driver-core/4.10.2/mongodb-driver-core-4.10.2.jar

USER 1001

CMD ["/bin/bash"]