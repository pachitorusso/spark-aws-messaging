import sys
from pyspark.sql import SparkSession

if __name__ == "__main__":
    if len(sys.argv) != 4:
        print("Missing parameters")
        sys.exit(-1)
    print("File: " + sys.argv[1])
    print("Endpoint: " + sys.argv[2])
    print("TopicArn: " + sys.argv[3])

    spark = SparkSession \
        .builder \
        .appName("SNS Write") \
        .getOrCreate()

    df = spark.read.text(sys.argv[1])
    df.show()
    df.printSchema()

    df.write.format("sns").mode("append") \
        .option("topicArn", sys.argv[3]) \
        .option("batchSize", "3") \
        .option("endpoint", sys.argv[2]) \
        .option("region", "us-east-1") \
        .save()

    spark.stop()
