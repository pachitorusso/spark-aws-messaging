package com.fabiogouw.spark.awsmessaging.sns;

import org.apache.spark.sql.connector.write.BatchWrite;
import org.apache.spark.sql.connector.write.Write;

public class SNSSinkWrite implements Write {

    private final SNSSinkOptions options;

    public SNSSinkWrite(SNSSinkOptions options) {
        this.options = options;
    }

    @Override
    public BatchWrite toBatch() {
        return new SNSSinkBatchWrite(options);
    }
}
