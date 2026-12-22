"""Bronze -> Silver -> Gold Delta pipeline (Databricks / PySpark)."""
from pyspark.sql import functions as F
from delta.tables import DeltaTable

def to_silver(spark, bronze_path, silver_path):
    bronze = spark.read.format("delta").load(bronze_path)
    silver = (bronze.dropDuplicates(["event_id"])
                    .filter(F.col("event_id").isNotNull())
                    .withColumn("event_date", F.to_date("event_ts"))
                    .withColumn("amount", F.col("amount").cast("double")))
    if DeltaTable.isDeltaTable(spark, silver_path):
        (DeltaTable.forPath(spark, silver_path).alias("t")
         .merge(silver.alias("s"), "t.event_id = s.event_id")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    else:
        silver.write.format("delta").mode("overwrite").save(silver_path)

def to_gold(spark, silver_path, gold_path):
    silver = spark.read.format("delta").load(silver_path)
    gold = (silver.groupBy("event_date", "category")
                  .agg(F.count("event_id").alias("events"),
                       F.round(F.sum("amount"), 2).alias("total_amount")))
    gold.write.format("delta").mode("overwrite").save(gold_path)
