import sys
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql import SparkSession

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Missing parameters")
        sys.exit(-1)
    print("Endpoint: " + sys.argv[1])
    print("TopicArn: " + sys.argv[2])

    spark = SparkSession \
        .builder \
        .appName("SNS Write") \
        .getOrCreate()

    data = [("value 1", "id1", "d1"),
            ("value 2", "id2", "d2"),
            ("value 3", "id1", "d3"),
            ("value 4", "id2", "d4")]

    schema = StructType([
        StructField("value", StringType(), False),
        StructField("group_id", StringType(), False),
        StructField("dedup_id", StringType(), False),
    ])

    df = spark.createDataFrame(data=data, schema=schema)
    df.show()
    df.printSchema()

    df.write.format("sns").mode("append") \
        .option("topicArn", sys.argv[2]) \
        .option("batchSize", "10") \
        .option("endpoint", sys.argv[1]) \
        .option("region", "us-east-1") \
        .save()

    spark.stop()
