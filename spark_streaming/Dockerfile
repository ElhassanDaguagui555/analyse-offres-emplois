FROM apache/spark:3.4.1

USER root

# Installer Python + pip
RUN apt-get update && \
    apt-get install -y python3-pip && \
    rm -rf /var/lib/apt/lists/*

# Installer les dépendances Python
RUN pip3 install --no-cache-dir numpy==1.24.3 vaderSentiment==3.3.2 pymongo pandas

# Copier le script
COPY job_pipeline.py /opt/spark-apps/job_pipeline.py

# Revenir à l'utilisateur spark
USER ${spark_uid}