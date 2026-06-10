package com.fabiogouw.spark.awsmessaging.sns;

import java.io.Serializable;

public class SNSSinkOptions implements Serializable {

    private final String region;
    private final String endpoint;
    private final String topicArn;
    private final int batchSize;
    private final int valueColumnIndex;
    private final int msgAttributesColumnIndex;
    private final int groupIdColumnIndex;
    private final int dedupIdColumnIndex;

    public SNSSinkOptions(String region,
                          String endpoint,
                          String topicArn,
                          int batchSize,
                          int valueColumnIndex,
                          int msgAttributesColumnIndex,
                          int groupIdColumnIndex,
                          int dedupIdColumnIndex) {
        this.region = region != null ? region : "us-east-1";
        this.endpoint = endpoint != null ? endpoint : "";
        this.topicArn = topicArn != null ? topicArn : "";
        this.batchSize = batchSize;
        this.valueColumnIndex = valueColumnIndex;
        this.msgAttributesColumnIndex = msgAttributesColumnIndex;
        this.groupIdColumnIndex = groupIdColumnIndex;
        this.dedupIdColumnIndex = dedupIdColumnIndex;
    }

    public String getRegion() {
        return region;
    }

    public String getEndpoint() {
        return endpoint;
    }

    public String getTopicArn() {
        return topicArn;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public int getValueColumnIndex() {
        return valueColumnIndex;
    }

    public int getMsgAttributesColumnIndex() {
        return msgAttributesColumnIndex;
    }

    public int getGroupIdColumnIndex() {
        return groupIdColumnIndex;
    }

    public int getDedupIdColumnIndex() {
        return dedupIdColumnIndex;
    }
}
