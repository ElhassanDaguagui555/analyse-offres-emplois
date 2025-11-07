# spark/main_local.py
import os
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType
import pymongo

# ----------------------------
# Configurations
# ----------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")  # Kafka local
MONGO_URI = os.getenv("MONGO_URI", "mongodb://root:rootpassword@localhost:27017/")  # MongoDB local

# ----------------------------
# Schéma des données Kafka
# ----------------------------
schema = StructType() \
    .add("title", StringType()) \
    .add("company", StringType()) \
    .add("location", StringType()) \
    .add("salary", StringType()) \
    .add("date_posted", StringType()) \
    .add("description", StringType()) \
    .add("url", StringType())

# ----------------------------
# Création de la session Spark en local
# ----------------------------
spark = SparkSession.builder \
    .appName("JobPipeline") \
    .master("local[*]") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ----------------------------
# Lecture du flux Kafka
# ----------------------------
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", "job_offers") \
    .option("startingOffsets", "latest") \
    .load()

# ----------------------------
# Conversion JSON
# ----------------------------
df_json = df.selectExpr("CAST(value AS STRING) as json_str")
df_parsed = df_json.select(from_json(col("json_str"), schema).alias("data")).select("data.*")

# ----------------------------
# Nettoyage de base
# ----------------------------
df_clean = df_parsed.filter(col("title").isNotNull() & col("company").isNotNull())

# ----------------------------
# Fonction pour écrire un batch dans MongoDB
# ----------------------------
def write_to_mongo(batch_df, batch_id):
    if batch_df.count() == 0:
        return

    pdf = batch_df.toPandas()
    pdf = pdf.where(pd.notnull(pdf), None)  # remplacer NaN par None

    try:
        client = pymongo.MongoClient(MONGO_URI)
        db = client["job_db"]
        collection = db["job_offers"]

        records = pdf.to_dict(orient="records")
        if records:
            collection.insert_many(records)
            print(f"✅ Batch {batch_id} inserted {len(records)} records into MongoDB")
        client.close()
    except Exception as e:
        print(f"❌ Error writing batch {batch_id} to MongoDB:", e)

# ----------------------------
# Lancer le streaming
# ----------------------------
query = df_clean.writeStream \
    .foreachBatch(write_to_mongo) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/spark_checkpoints/job_pipeline") \
    .start()

query.awaitTermination()
