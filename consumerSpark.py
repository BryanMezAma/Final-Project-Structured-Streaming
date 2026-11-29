import os
import shutil
from pathlib import Path

import pyspark.sql.functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, DoubleType)
from pcamarillor.spark_utils import SparkUtils

neo4j_url = "bolt://neo4j-iteso:7687"
neo4j_user = "neo4j"
neo4j_passwd = os.environ["NEO4J_PASSWORD"]  
kafka_broker = "kafka:9093"
topic = "parking-events"

packages = ("org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3,"
            "org.neo4j:neo4j-connector-apache-spark_2.13:5.3.10_for_spark_3")
su = SparkUtils("Parking Spark Neo4j", "local[*]", spark_packages=packages)
su.spark.conf.set("spark.sql.session.timeZone", "UTC")

checkpoint_events = "/opt/spark/work-dir/checkpoints/parking_events"
checkpoint_metrics = "/opt/spark/work-dir/checkpoints/parking_metrics"
for path in (checkpoint_events, checkpoint_metrics):
    folder = Path(path)
    if folder.exists() and folder.is_dir():
        shutil.rmtree(folder)

schema = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_time", StringType()),
    StructField("visit_id", StringType()),
    StructField("license_plate", StringType()),
    StructField("model", StringType()),
    StructField("owner", StringType()),
    StructField("parking_id", StringType()),
    StructField("parking_name", StringType()),
    StructField("total_capacity", IntegerType()),
    StructField("space_id", StringType()),
    StructField("zone", StringType()),
    StructField("type_space", StringType()),
    StructField("destination", StringType()),
    StructField("estimated_minutes_return", IntegerType()),
    StructField("minutes", IntegerType()),
    StructField("total_cost", DoubleType()),
    StructField("payment_type", StringType()),
])

kafka_df = (su.spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", kafka_broker)
            .option("subscribe", topic)
            .option("startingOffsets", "latest")
            .load())


df_input = kafka_df.selectExpr("CAST(value AS STRING) AS value")
events = (df_input
          .select(F.from_json(F.col("value"), schema).alias("e"))
          .select("e.*")
          .withColumn("event_ts", F.to_timestamp("event_time")))

event_query = """
MERGE (p:Parking {parking_id: event.parking_id})
  SET p.name = event.parking_name, p.total_capacity = event.total_capacity
MERGE (s:Space {space_id: event.space_id})
  SET s.zone = event.zone, s.type = event.type_space
MERGE (s)-[:BELONGS_TO]->(p)
MERGE (c:Car {license_plate: event.license_plate})
  SET c.model = event.model, c.owner = event.owner
MERGE (d:Destination {destination_name: event.destination})
MERGE (c)-[g:GOES_TO]->(d)
  SET g.estimated_minutes = event.estimated_minutes_return
MERGE (c)-[r:PARKED_IN {visit_id: event.visit_id}]->(s)
FOREACH (_ IN CASE WHEN event.event_type = 'ENTRY' THEN [1] ELSE [] END |
  SET r.entry_time = event.event_time)
FOREACH (_ IN CASE WHEN event.event_type = 'EXIT' THEN [1] ELSE [] END |
  SET r.exit_time = event.event_time, r.minutes = event.minutes,
      r.total_cost = event.total_cost, r.payment_type = event.payment_type)
"""

metric_query = """
MATCH (p:Parking {parking_id: event.parking_id})
MERGE (m:Metric {parking_id: event.parking_id,
                 window_start: event.window_start, engine: 'spark'})
  SET m.window_end = event.window_end, m.entries = event.entries,
      m.exits = event.exits, m.net_occupancy = event.entries - event.exits,
      m.revenue = event.revenue
MERGE (p)-[:HAS_METRIC]->(m)
"""

query_1 = (events.writeStream
           .trigger(processingTime="5 seconds")
           .foreachBatch(lambda df, batch_id: df.drop("event_ts").coalesce(1)
                         .write.format("org.neo4j.spark.DataSource")
                         .mode("Overwrite")
                         .option("url", neo4j_url)
                         .option("authentication.basic.username", neo4j_user)
                         .option("authentication.basic.password", neo4j_passwd)
                         .option("query", event_query)
                         .save())
           .option("checkpointLocation", checkpoint_events)
           .start())

metrics = (events
           .withWatermark("event_ts", "5 seconds")
           .groupBy(F.window("event_ts", "1 minute"), "parking_id")
           .agg(F.sum(F.when(F.col("event_type") == "ENTRY", 1).otherwise(0)).alias("entries"),
                F.sum(F.when(F.col("event_type") == "EXIT", 1).otherwise(0)).alias("exits"),
                F.sum(F.coalesce(F.col("total_cost"), F.lit(0.0))).alias("revenue"))
           .select("parking_id",
                   F.date_format("window.start", "yyyy-MM-dd HH:mm:ss").alias("window_start"),
                   F.date_format("window.end", "yyyy-MM-dd HH:mm:ss").alias("window_end"),
                   "entries", "exits", "revenue"))

query_2 = (metrics.writeStream
           .outputMode("append")
           .foreachBatch(lambda df, batch_id: df.coalesce(1)
                         .write.format("org.neo4j.spark.DataSource")
                         .mode("Overwrite")
                         .option("url", neo4j_url)
                         .option("authentication.basic.username", neo4j_user)
                         .option("authentication.basic.password", neo4j_passwd)
                         .option("query", metric_query)
                         .save())
           .option("checkpointLocation", checkpoint_metrics)
           .start())

su.spark.streams.awaitAnyTermination()