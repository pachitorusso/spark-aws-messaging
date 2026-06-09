package com.fabiogouw.spark.awsmessaging.sns;

import org.apache.spark.sql.connector.write.*;

public class SNSSinkBatchWrite implements BatchWrite {

    private final SNSSinkOptions options;

    public SNSSinkBatchWrite(SNSSinkOptions options) {
        this.options = options;
    }

    @Override
    public DataWriterFactory createBatchWriterFactory(PhysicalWriteInfo info) {
        return new SNSSinkDataWriterFactory(options);
    }

    @Override
    public void commit(WriterCommitMessage[] messages) {
        // nothing to commit here, since this sink is not atomic
    }

    @Override
    public void abort(WriterCommitMessage[] messages) {
        // nothing to abort here, since this sink is not atomic
    }
}
