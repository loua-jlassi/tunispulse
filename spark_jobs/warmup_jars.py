"""Télécharge le connecteur Kafka pendant le build Docker, pas au premier lancement."""

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.master("local[1]")
    .appName("tunispulse-warmup")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.stop()
