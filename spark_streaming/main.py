import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import pymongo
from pyspark import StorageLevel

# Configuration
KAFKA_BOOTSTRAP = "kafka:9092"
MONGO_URI = "mongodb://root:rootpassword@mongodb:27017/"
CHECKPOINT_LOCATION = "/tmp/spark-checkpoints/job-pipeline"

# Schéma des données
job_schema = StructType([
    StructField("title", StringType(), True),
    StructField("company", StringType(), True),
    StructField("location", StringType(), True),
    StructField("salary", StringType(), True),
    StructField("date_posted", StringType(), True),
    StructField("description", StringType(), True),
    StructField("url", StringType(), True),
    StructField("source", StringType(), True),
    StructField("scraped_at", StringType(), True),
    StructField("contract_type", StringType(), True),
    StructField("experience_level", StringType(), True),
    StructField("technologies", ArrayType(StringType()), True),
    StructField("remote", BooleanType(), True)
])

def create_spark_session():
    """Crée et configure la session Spark"""
    return SparkSession.builder \
        .appName("JobOfferProcessor") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0,"
                "org.mongodb.spark:mongo-spark-connector_2.12:10.1.1") \
        .getOrCreate()

def process_dataframe(df):
    """Traite et enrichit les données"""
    
    # Nettoyage de base
    processed_df = df.filter(
        col("title").isNotNull() & 
        col("company").isNotNull() &
        col("location").isNotNull()
    )
    
    # Extraction de la ville depuis location
    processed_df = processed_df.withColumn(
        "city",
        regexp_extract(col("location"), r"^([^,]+)", 1)
    )
    
    # Normalisation des titres
    processed_df = processed_df.withColumn(
        "title_normalized",
        lower(regexp_replace(col("title"), r"[^a-zA-Z\s]", ""))
    )
    
    # Catégorisation des postes
    def categorize_title(title):
        if not title:
            return 'Other Data Role'
        title_lower = title.lower()
        if any(word in title_lower for word in ['scientist', 'science']):
            return 'Data Scientist'
        elif any(word in title_lower for word in ['engineer', 'engineering']):
            return 'Data Engineer'
        elif any(word in title_lower for word in ['analyst', 'analytics']):
            return 'Data Analyst'
        elif any(word in title_lower for word in ['machine learning', 'ml', 'ai']):
            return 'ML Engineer'
        else:
            return 'Other Data Role'
    
    categorize_udf = udf(categorize_title, StringType())
    processed_df = processed_df.withColumn("job_category", categorize_udf(col("title")))
    
    # Extraction du salaire moyen
    def extract_avg_salary(salary):
        if not salary or salary == "Non spécifié":
            return None
        
        try:
            # Gère les formats "45k-55k", "€50,000-€60,000", etc.
            salary_clean = salary.lower().replace('€', '').replace(',', '').replace(' ', '')
            numbers = []
            
            # Format "45k-55k"
            if 'k' in salary_clean:
                parts = salary_clean.split('-')
                for part in parts:
                    num = part.replace('k', '').strip()
                    if num.replace('.', '').isdigit():
                        numbers.append(float(num) * 1000)
            
            # Format numérique simple
            elif salary_clean.replace('-', '').replace('.', '').isdigit():
                parts = salary_clean.split('-')
                for part in parts:
                    if part.strip().isdigit():
                        numbers.append(float(part))
            
            return sum(numbers) / len(numbers) if numbers else None
        except:
            return None
    
    extract_salary_udf = udf(extract_avg_salary, DoubleType())
    processed_df = processed_df.withColumn("avg_salary", extract_salary_udf(col("salary")))
    
    # Ajout de timestamp de traitement
    processed_df = processed_df.withColumn("processed_at", current_timestamp())
    
    return processed_df

def write_to_mongo(batch_df, batch_id):
    """Écrit un batch de données dans MongoDB"""
    try:
        if batch_df.count() > 0:
            # Écriture avec PyMongo pour plus de contrôle
            records = batch_df.collect()
            
            client = pymongo.MongoClient(MONGO_URI)
            db = client["job_db"]
            collection = db["processed_offers"]
            
            # Conversion des Row en dict
            records_dict = []
            for row in records:
                record = row.asDict()
                # Conversion des types Spark en types Python natifs
                for key, value in record.items():
                    if hasattr(value, '__class__') and 'Decimal' in str(value.__class__):
                        record[key] = float(value)
                records_dict.append(record)
            
            if records_dict:
                collection.insert_many(records_dict)
                print(f"✅ Batch {batch_id}: {len(records_dict)} offres écrites dans MongoDB")
            
            client.close()
            
    except Exception as e:
        print(f"❌ Erreur lors de l'écriture du batch {batch_id}: {e}")

def main():
    print("🚀 Démarrage du Spark Streaming Processor...")
    
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        # Lecture du stream Kafka
        df = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
            .option("subscribe", "job_offers") \
            .option("startingOffsets", "latest") \
            .option("failOnDataLoss", "false") \
            .load()
        
        # Conversion JSON
        json_df = df.select(
            col("timestamp"),
            from_json(col("value").cast("string"), job_schema).alias("data")
        ).select("timestamp", "data.*")
        
        # Traitement des données
        processed_df = process_dataframe(json_df)
        
        # Écriture console pour debug
        console_query = processed_df.writeStream \
            .outputMode("append") \
            .format("console") \
            .option("truncate", "false") \
            .start()
        
        # Écriture MongoDB avec foreachBatch
        mongo_query = processed_df.writeStream \
            .foreachBatch(write_to_mongo) \
            .outputMode("append") \
            .option("checkpointLocation", CHECKPOINT_LOCATION) \
            .start()
        
        print("📊 Spark Streaming démarré avec succès!")
        print("📍 Console disponible sur: http://localhost:8080")
        
        # Attente des requêtes
        mongo_query.awaitTermination()
        
    except Exception as e:
        print(f"❌ Erreur dans le Spark Streaming: {e}")
        raise

if __name__ == "__main__":
    main()