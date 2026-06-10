package com.fabiogouw.spark.awsmessaging.sns;

import com.amazonaws.services.sns.AmazonSNS;
import com.amazonaws.services.sns.model.*;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.util.MapData;
import org.apache.spark.sql.connector.write.DataWriter;
import org.apache.spark.sql.connector.write.WriterCommitMessage;
import org.apache.spark.sql.types.DataTypes;

import java.io.IOException;
import java.util.*;

public class SNSSinkDataWriter implements DataWriter<InternalRow> {

    // SNS PublishBatch accepts at most 10 entries per call.
    private static final int SNS_MAX_BATCH_SIZE = 10;

    private final int partitionId;
    private final long taskId;
    private final AmazonSNS sns;
    private final List<PublishBatchRequestEntry> messages = new ArrayList<>();
    private final int batchMaxSize;
    private final String topicArn;
    private final int valueColumnIndex;
    private final int msgAttributesColumnIndex;
    private final int groupIdColumnIndex;
    private final int dedupIdColumnIndex;

    public SNSSinkDataWriter(int partitionId,
                             long taskId,
                             AmazonSNS sns,
                             int batchMaxSize,
                             String topicArn,
                             int valueColumnIndex,
                             int msgAttributesColumnIndex,
                             int groupIdColumnIndex,
                             int dedupIdColumnIndex) {
        this.partitionId = partitionId;
        this.taskId = taskId;
        // Cap the effective batch at SNS's hard limit of 10 entries per publishBatch call.
        this.batchMaxSize = Math.min(batchMaxSize, SNS_MAX_BATCH_SIZE);
        this.sns = sns;
        this.topicArn = topicArn;
        this.valueColumnIndex = valueColumnIndex;
        this.msgAttributesColumnIndex = msgAttributesColumnIndex;
        this.groupIdColumnIndex = groupIdColumnIndex;
        this.dedupIdColumnIndex = dedupIdColumnIndex;
    }

    @Override
    public void write(InternalRow record) throws IOException {
        Optional<MapData> msgAttributesData = Optional.empty();
        if (msgAttributesColumnIndex >= 0) {
            msgAttributesData = Optional.of(record.getMap(msgAttributesColumnIndex));
        }
        PublishBatchRequestEntry msg = new PublishBatchRequestEntry()
                .withMessage(record.getString(valueColumnIndex))
                .withMessageAttributes(convertMapData(msgAttributesData))
                .withId(UUID.randomUUID().toString());
        if (groupIdColumnIndex >= 0) {
            msg = msg.withMessageGroupId(record.getString(groupIdColumnIndex));
        }
        if (dedupIdColumnIndex >= 0) {
            msg = msg.withMessageDeduplicationId(record.getString(dedupIdColumnIndex));
        }
        messages.add(msg);
        if (messages.size() >= batchMaxSize) {
            sendMessages();
        }
    }

    private Map<String, MessageAttributeValue> convertMapData(Optional<MapData> attributesData) {
        final Map<String, MessageAttributeValue> attributes = new HashMap<>();
        attributesData.ifPresent(mapData -> mapData.foreach(DataTypes.StringType, DataTypes.StringType, (key, value) -> {
            attributes.put(key.toString(), new MessageAttributeValue()
                    .withDataType("String")
                    .withStringValue(value.toString()));
            return null;
        }));
        return attributes;
    }

    @Override
    public WriterCommitMessage commit() {
        if (!messages.isEmpty()) {
            sendMessages();
        }
        return new SNSSinkWriterCommitMessage(partitionId, taskId);
    }

    @Override
    public void abort() {
        // nothing to abort here, since this sink is not atomic
    }

    @Override
    public void close() {
        // nothing to close
    }

    private void sendMessages() {
        final PublishBatchRequest batch = new PublishBatchRequest()
                .withTopicArn(topicArn)
                .withPublishBatchRequestEntries(messages);
        PublishBatchResult result = sns.publishBatch(batch);
        final List<BatchResultErrorEntry> errors = result.getFailed();
        if (errors != null && !errors.isEmpty()) {
            throw new SNSSinkBatchResultException.Builder().withErrors(errors).build();
        }
        messages.clear();
    }
}
