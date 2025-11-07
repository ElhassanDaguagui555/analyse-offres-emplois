import os
import json
import logging
from statistics import mean


from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import *
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.broadcast import Broadcast
from pyspark.sql.functions import pandas_udf

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

# ------------------------------
# Configuration
# ------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "job_offers")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://root:rootpassword@mongo:27017")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/spark_checkpoints/job_pipeline_ds")
COEFS_PATH = os.getenv("COEFS_PATH", "/tmp/salary_coefs.json")

# ------------------------------
# Logger
# ------------------------------
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("job_pipeline")

# ------------------------------
# Spark session
# ------------------------------
spark = SparkSession.builder \
    .appName("JobPipelineDS") \
    .config("spark.mongodb.output.uri", f"{MONGO_URI}/job_offers.processed") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
logger.info("SPARK SESSION STARTED")

# ------------------------------
# Schema
# ------------------------------
schema = StructType([
    StructField("title", StringType(), True),
    StructField("company", StringType(), True),
    StructField("location", StringType(), True),
    StructField("description", StringType(), True),
    StructField("salary", DoubleType(), True),
    StructField("skills", ArrayType(StringType()), True),
])

# ------------------------------
# Train toy model & extract coefs
# ------------------------------
def train_and_extract_coefs(path: str = COEFS_PATH):
    data = [
        ("Junior Data Analyst", 2, 55000.0),
        ("Data Engineer", 5, 85000.0),
        ("Senior ML Engineer", 8, 130000.0),
        ("Lead Data Scientist", 10, 160000.0),
        ("Intern", 0, 30000.0),
    ]
    df = spark.createDataFrame(data, ["title", "years_experience", "salary"])
    assembler = VectorAssembler(inputCols=["years_experience"], outputCol="features")
    lr = LinearRegression(featuresCol="features", labelCol="salary")
    pipeline = Pipeline(stages=[assembler, lr])
    model = pipeline.fit(df)

    lr_model = model.stages[-1]
    intercept = float(lr_model.intercept)
    coef = float(lr_model.coefficients[0])

    coefs = {"intercept": intercept, "coef": coef}
    try:
        with open(path, "w") as f:
            json.dump(coefs, f)
        logger.info(f"COEFS SAVED: {coefs}")
    except Exception as e:
        logger.warning(f"Could not save coefs to {path}: {e}")

    return coefs

# Load or train coefficients
if os.path.exists(COEFS_PATH):
    try:
        with open(COEFS_PATH) as f:
            salary_coefs = json.load(f)
        logger.info(f"COEFS LOADED: {salary_coefs}")
    except Exception as e:
        logger.warning(f"Failed loading coefs: {e} - retraining")
        salary_coefs = train_and_extract_coefs()
else:
    salary_coefs = train_and_extract_coefs()

# Broadcast coefs
coefs_broadcast: Broadcast = spark.sparkContext.broadcast(salary_coefs)
logger.info("COEFS BROADCASTED")

# ------------------------------
# Sentiment UDF (vectorized VADER)
# ------------------------------
from pyspark.sql.functions import udf
from pyspark.sql.types import DoubleType
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

analyzer = SentimentIntensityAnalyzer()

@udf(DoubleType())
def sentiment_udf(text):
    if not text:
        return 0.0
    return float(analyzer.polarity_scores(text).get("compound", 0.0))

# ------------------------------
# Skill -> score mapping
# ------------------------------
SKILL_WEIGHTS = {
    "python": 0.95,
    "spark": 0.9,
    "pyspark": 0.9,
    "sql": 0.8,
    "machine learning": 1.0,
    "ml": 1.0,
    "deep learning": 1.0,
    "tensorflow": 0.85,
    "pytorch": 0.85,
    "java": 0.6,
    "c++": 0.6,
    "docker": 0.7,
    "kubernetes": 0.7,
}

@F.udf(returnType=ArrayType(FloatType()))
def map_skills_to_scores(skills):
    if not skills:
        return []
    out = []
    for s in skills:
        if s is None:
            continue
        s_str = str(s).strip()
        try:
            val = float(s_str)
            out.append(float(val))
            continue
        except Exception:
            pass
        key = s_str.lower()
        out.append(float(SKILL_WEIGHTS.get(key, 0.5)))
    return out

# ------------------------------
# Kafka input stream
# ------------------------------
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "earliest") \
    .load()

json_df = kafka_df.select(
    F.from_json(F.col("value").cast("string"), schema).alias("data")
).select("data.*")

# ------------------------------
# Batch processor
# ------------------------------
def process_batch(df, batch_id):
    try:
        if df.rdd.isEmpty():
            logger.info(f"Empty batch {batch_id} - skipping")
            return

        cnt = df.count()
        logger.info(f"Processing batch {batch_id} with {cnt} records")

        # Map skills to numeric scores
        df = df.withColumn("skill_scores_float", map_skills_to_scores(F.col("skills")))

        # Compute avg_skill_score
        df = df.withColumn(
            "avg_skill_score",
            F.when(
                F.size("skill_scores_float") > 0,
                F.expr("aggregate(skill_scores_float, 0D, (acc, x) -> acc + x) / size(skill_scores_float)")
            ).otherwise(None)
        )

        # Predicted salary using broadcasted coefs
        intercept = float(coefs_broadcast.value.get("intercept", 0.0))
        coef = float(coefs_broadcast.value.get("coef", 0.0))

        df = df.withColumn(
            "predicted_salary",
            F.when(
                F.col("avg_skill_score").isNotNull(),
                F.least(F.greatest(F.lit(intercept) + F.col("avg_skill_score") * F.lit(coef), F.lit(30000.0)), F.lit(200000.0))
            ).otherwise(None)
        )

        # Sentiment score
        df = df.withColumn("sentiment_score", sentiment_udf(F.col("description")))

        # Final selection
        result_df = df.select(
            "title", "company", "location", "description", "salary",
            F.col("avg_skill_score"),
            F.col("predicted_salary"),
            F.col("sentiment_score"),
            F.current_timestamp().alias("processed_at")
        )

        # Write to MongoDB
        try:
            result_df.write \
                .format("mongodb") \
                .mode("append") \
                .option("uri", MONGO_URI) \
                .option("database", "job_offers") \
                .option("collection", "processed") \
                .save()
            logger.info(f"Batch {batch_id} written to MongoDB ({cnt} records)")
        except Exception as e:
            logger.exception(f"Failed writing batch {batch_id} to MongoDB: {e}")

    except Exception as e:
        logger.exception(f"Error processing batch {batch_id}: {e}")

# ------------------------------
# Start streaming query
# ------------------------------
query = (
    json_df.writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", CHECKPOINT_DIR)
    .trigger(processingTime="10 seconds")
    .start()
)

logger.info("STREAMING STARTED → MongoDB: job_offers.processed")
query.awaitTermination()
