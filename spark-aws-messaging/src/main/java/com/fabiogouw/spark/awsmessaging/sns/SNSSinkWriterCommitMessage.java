package com.fabiogouw.spark.awsmessaging.sns;

import org.apache.spark.sql.connector.write.WriterCommitMessage;

import java.util.Objects;

public class SNSSinkWriterCommitMessage implements WriterCommitMessage {

    private final int partitionId;
    private final long taskId;

    public SNSSinkWriterCommitMessage(int partitionId, long taskId) {
        this.partitionId = partitionId;
        this.taskId = taskId;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof SNSSinkWriterCommitMessage)) return false;
        SNSSinkWriterCommitMessage that = (SNSSinkWriterCommitMessage) o;
        return partitionId == that.partitionId;
    }

    @Override
    public int hashCode() {
        return Objects.hash(partitionId + taskId);
    }
}
