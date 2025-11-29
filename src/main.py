# sample_pyspark_app.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower


def main():
    # 1) Create SparkSession
    spark = SparkSession.builder \
        .appName("MyLocalPySparkApp") \
        .getOrCreate()

    # 2) Read a CSV file (assuming header + infer schema)
    df = spark.read.csv("/opt/src/ZILLOW_DATA_962c837a6ccefddddf190101e0bafdaf.csv", header=True, inferSchema=True)

    # 3) Show schema + first rows
    print("=== Schema ===")
    df.printSchema()
    print("=== First 5 rows ===")
    df.show(5)

    # 4) Some simple transformations — e.g. uppercase the name,
    #    filter rows where age > 30, select some columns
    df2 = df.withColumn("indicator_lower", lower(col("indicator_id"))) \
            .filter(col("value") > 30000) \
            .select("indicator_lower", "value", "region_id")

    print("=== Filtered / Transformed rows ===")
    df2.show(10)

    # 5) Count how many rows satisfy condition
    count = df2.count()
    print(f"Number of people older than 30: {count}")

    # create a RDD
    rdd = spark.sparkContext.parallelize([1, 2, 3, 4, 5])
    print("=== RDD contents ===")
    print(rdd.collect())
    # Stop the SparkSession
    spark.stop()

main()
