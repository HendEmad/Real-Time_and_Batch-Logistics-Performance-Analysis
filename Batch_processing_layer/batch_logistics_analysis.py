from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, sum as spark_sum, col, count
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def main():
    # Task 1: Spark Session
    spark = (
        SparkSession.builder.appName("LogisticsBatchLayer-Part1-DataIngestion")
                            .master("spark://spark-master:7077")
                            .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
                            .getOrCreate())
    # input_path = "/data/logistics/smart_logistics.csv"
    input_path = "hdfs:///data/logistics/smart_logistics.csv"
    df = (spark.read.option("header", "true").option("inferSchema", "true").csv(input_path))
    print("Schema: ")
    df.printSchema()
    print("Data Sample: ")
    df.show(10, truncate=False)
    df.createOrReplaceTempView("logistics_raw")

    # Task 2: Asset utilization score
    asset_scores = (df.groupBy("Asset_ID")
                      .agg(avg("Asset_Utilization")
                      .alias("avg_asset_utilization"), 
                      spark_sum("Logistics_Delay")
                      .alias("total_delay_count")))
    print("=== Asset Utilization Score per Asset_ID ===")
    asset_scores.show(20, truncate=False)

    # Task 3: Top 5 delay reasons
    top_delay_reasons = (df.filter(col("Logistics_Delay_Reason")
                           .isNotNull() & (col("Logistics_Delay_Reason") != ""))
                           .groupBy("Logistics_Delay_Reason")
                           .agg(count("*").alias("delay_count"))
                           .orderBy(col("delay_count").desc()).limit(5))
    print("=== Top 5 Logistic Delay Reasons ===")
    top_delay_reasons.show(truncate=False)

    # Task 4: Route Performance Ranking
    region = (df.withColumn("Region_Lat", 
                            F.round(F.col("Latitude"), 2))
                            .withColumn("Region_Lon", 
                                        F.round(F.col("Longitude"), 2)))
    region_waiting = (region.groupBy("Region_Lat", "Region_Lon")
                            .agg(F.avg("Waiting_Time")
                                  .alias("avg_waiting_time"),
                                  F.count("*")
                                  .alias("region_sample_count")))
    w = Window.orderBy(F.col("avg_waiting_time").desc())
    top_10_regions = (region_waiting.withColumn("rank", F.row_number()
                                                .over(w))
                                                .filter(F.col("rank") <= 10))
    print("=== Top 10 Regions with Highest Average Waiting Time ===")
    top_10_regions.show(truncate=False)
    
    # Task 5: Batch Result Storage
    base_output_path = "/results/batch"
    asset_scores_path = base_output_path + "/asset_utilization_scores"
    top_delay_reasons_path = base_output_path + "/top_delay_reasons"
    top_10_regions_path = base_output_path + "/top_10_regions"

    (asset_scores.orderBy("Asset_ID").write.mode("overwrite").parquet(asset_scores_path))
    print("5.a. Asset utilization scores written to HDFS at: " + asset_scores_path)
    (top_delay_reasons.write.mode("overwrite").parquet(top_delay_reasons_path))
    print("5.b. Top 5 delay reasons written to HDFS at: " + top_delay_reasons_path)
    (top_10_regions.write.mode("overwrite").parquet(top_10_regions_path))
    print("5.c. Top 10 regions with highest average waiting time written to HDFS at: " + top_10_regions_path)

    print("=== Read back parequet files for verification: ===")
    spark.read.parquet(asset_scores_path).show(5, truncate=False)
    spark.read.parquet(top_delay_reasons_path).show(5, truncate=False)
    spark.read.parquet(top_10_regions_path).show(5, truncate=False)
    spark.stop()

if __name__ == "__main__":
    main()