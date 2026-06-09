package com.fabiogouw.spark.awsmessaging.sqs;

import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
public class Spark3_4_4IntegrationTest extends SparkIntegrationTest {

    public Spark3_4_4IntegrationTest() {
        super("apache/spark:3.4.4");
    }
}
