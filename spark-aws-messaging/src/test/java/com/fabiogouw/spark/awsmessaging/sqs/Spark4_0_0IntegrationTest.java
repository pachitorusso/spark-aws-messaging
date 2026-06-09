package com.fabiogouw.spark.awsmessaging.sqs;

import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
public class Spark4_0_0IntegrationTest extends SparkIntegrationTest {

    public Spark4_0_0IntegrationTest() {
        super("apache/spark:4.0.0");
    }
}
