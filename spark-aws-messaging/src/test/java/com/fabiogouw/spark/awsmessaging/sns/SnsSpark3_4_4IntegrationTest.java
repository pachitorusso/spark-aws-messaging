package com.fabiogouw.spark.awsmessaging.sns;

import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
public class SnsSpark3_4_4IntegrationTest extends SnsSparkIntegrationTest {
    public SnsSpark3_4_4IntegrationTest() {
        super("apache/spark:3.4.4");
    }
}
