# Spark - AWS SQS Sink
A custom sink provider for Apache Spark that sends the contents of a dataframe to AWS SQS.

It grabs the content of the first column of the dataframe and sends it to an AWS SQS queue. It needs the following parameters:
- **region** of the queue (us-east-2, for instance)
- **name** of the queue
- **batch size** so we can group N messages in one call
- **queueOwnerAWSAccountId** you might have an architecture where the Spark job and the SQS are in different AWS accounts. In that case, you can specify one extra option to make the writer aware of which account to use. This is an optional argument.

```java
df.write()
        .format("sqs")
        .mode(SaveMode.Append)
        .option("region", "us-east-2")
        .option("queueName", "my-test-queue")
        .option("batchSize", "10")
        .option("queueOwnerAWSAccountId", "123456789012") // optional
        .save();
```

The dataframe:
- must have a column called **value** (string), because this column will be used as the body of each message.
- may have a column called **msg_attributes** (map of [string, string]). In this case, the library will add each key/value as a [metadata attribute](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-message-metadata.html) to the SQS message.
- may have a column called **group_id** (string). In this case, the library will add the group id used by [FIFO queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/using-messagegroupid-property.html).

The folder [/spark-aws-messaging/src/test/resources](/spark-aws-messaging/src/test/resources) contains some PySpark simple examples used in the integration tests (the *endpoint* option is not required).

Don't forget you'll need to configure the default credentials in your machine before running the example. See
[Configuration and credential file settings](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-files.html) for more information.

It also needs the *com.amazonaws:aws-java-sdk-sqs* package to run, so you can provide it through the *packages* parameter of spark-submit.

The following command can be used to run the sample of how to use this library.

``` bash
spark-submit \
--packages com.fabiogouw:spark-aws-messaging:1.1.0,com.amazonaws:aws-java-sdk-sqs:1.12.13 \
test.py sample.txt
```

And this is the test.py file content.

``` python
import sys 
from operator import add

from pyspark.sql import SparkSession

if __name__ == "__main__":
    print("File: " + sys.argv[1])

    spark = SparkSession\
        .builder\
        .appName("SQS Write")\
        .getOrCreate()

    df = spark.read.text(sys.argv[1])
    df.show()
    df.printSchema()

    df.write.format("sqs").mode("append")\
        .option("queueName", "test")\
        .option("batchSize", "10") \
        .option("region", "us-east-2") \
        .save()

    spark.stop()
```
This library is available at Maven Central repository, so you can reference it in your project with the following snippet.

``` xml
<dependency>
    <groupId>com.fabiogouw</groupId>
    <artifactId>spark-aws-messaging</artifactId>
    <version>1.1.0</version>
</dependency>
```

The IAM permissions needed for this library to write on a SQS queue are *sqs:GetQueueUrl* and *sqs:SendMessage*.

# Spark - AWS SNS Sink

The same library also provides an SNS sink, used through the short name `sns`:

```java
df.write()
  .format("sns")
  .mode("append")
  .option("topicArn", "arn:aws:sns:us-east-1:123456789012:my-topic")
  .option("region", "us-east-1")   // default: us-east-1
  .option("batchSize", "10")       // default: 1000, effectively capped at SNS's 10 entries/call
  .save();
```

The DataFrame:

- must have a column called **value** (string) → used as the SNS message body.
- may have a column called **msg_attributes** (map of [string, string]) → added as SNS message attributes (each typed `String`).
- may have a column called **group_id** (string) → set as `MessageGroupId` for FIFO topics.
- may have a column called **dedup_id** (string) → set as `MessageDeduplicationId` for FIFO topics that don't have content-based deduplication enabled.

Options:

- **topicArn** (required) — the full topic ARN. Because the ARN carries the account id, cross-account publishing works without extra configuration.
- **region** — region of the SNS client (default `us-east-1`).
- **batchSize** — buffer flush threshold; capped at 10, the SNS `PublishBatch` limit (default 1000).
- **endpoint** — custom endpoint, mainly for LocalStack.

Messages are sent with `PublishBatch`. If any entry in a batch fails, the whole task fails with `SNSSinkBatchResultException` (at-least-once, non-atomic — same semantics as the SQS sink).

The IAM permission needed for this library to publish to an SNS topic is *sns:Publish*.

It needs the *com.amazonaws:aws-java-sdk-sns* package at runtime, provided through the *packages* (or *jars*) parameter of spark-submit.

### Supported Spark versions

The SNS sink uses the modern DataSource V2 write API (`WriteBuilder.build()` → `Write.toBatch()`) and supports **Spark 3.2 through 4.0** (it does not support Spark 3.1.x). The SQS sink continues to support older Spark versions.

## Messaging delivery semantics and error handling

The sink is at least once  so some messages might be duplicated. If something wrong happens when the data is being written by a worker node, Spark will retry the task in another node. Messages that have already been sent could be sent again.

## Architecture

It's easy to get lost while understanding all the classes are needed, so we can create a custom sink for Spark. Here's a class diagram to make it a little easy to find yourself. Start at SQSSinkProvider, it's the class that we configure in Spark code as a *format* method's value.

![Class diagram showing all the classes needed to implement a custom sink](/doc/assets/Class%20Diagram-Page-1.png "Class diagram showing all the classes needed to implement a custom sink")

## How to

- [Use this library with AWS Glue](doc/aws-glue.md)
