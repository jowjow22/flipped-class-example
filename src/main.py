# sample_pyspark_app.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower
import time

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
            .select("indicator_lower", "value", "region_id") \
            .orderBy(col("value").desc())

    print("=== Filtered / Transformed rows ===")
    df2.show(10)

    # 5) Count how many rows satisfy condition
    count = df2.count()
    print(f"Number of people older than 30: {count}")

    # read the file as rdd
    rdd = spark.sparkContext.textFile("/opt/src/ZILLOW_DATA_962c837a6ccefddddf190101e0bafdaf.csv")
    # remove the header
    header = rdd.first()
    rdd_no_header = rdd.filter(lambda line: line != header)
    # count the number of lines
    line_count = rdd_no_header.count()
    print(f"Number of lines in the CSV (excluding header): {line_count}")

    # sleep for a while to allow inspection of the Spark UI
    print("Sleeping for 60 seconds to allow inspection of the Spark UI...")
    time.sleep(180)
    # Stop the SparkSession

main()
