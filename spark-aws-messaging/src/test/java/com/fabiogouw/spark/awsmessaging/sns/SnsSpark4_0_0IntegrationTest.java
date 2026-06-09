package com.fabiogouw.spark.awsmessaging.sns;

import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
public class SnsSpark4_0_0IntegrationTest extends SnsSparkIntegrationTest {
    public SnsSpark4_0_0IntegrationTest() {
        super("apache/spark:4.0.0");
    }
}
