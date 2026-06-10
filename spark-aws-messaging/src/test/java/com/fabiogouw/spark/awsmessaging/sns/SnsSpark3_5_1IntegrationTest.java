package com.fabiogouw.spark.awsmessaging.sns;

import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
public class SnsSpark3_5_1IntegrationTest extends SnsSparkIntegrationTest {
    public SnsSpark3_5_1IntegrationTest() {
        super("apache/spark:3.5.1");
    }
}
