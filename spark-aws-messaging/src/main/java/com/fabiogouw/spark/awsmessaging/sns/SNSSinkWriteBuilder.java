package com.fabiogouw.spark.awsmessaging.sns;

import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.Write;
import org.apache.spark.sql.connector.write.WriteBuilder;
import org.apache.spark.sql.types.StructType;

public class SNSSinkWriteBuilder implements WriteBuilder {

    private final LogicalWriteInfo info;
    private static final String VALUE_COLUMN_NAME = "value";
    private static final String MESSAGE_ATTRIBUTES_COLUMN_NAME = "msg_attributes";
    private static final String GROUP_ID_COLUMN_NAME = "group_id";
    private static final String DEDUP_ID_COLUMN_NAME = "dedup_id";

    public SNSSinkWriteBuilder(LogicalWriteInfo info) {
        this.info = info;
    }

    @Override
    public Write build() {
        int batchSize = Integer.parseInt(info.options().getOrDefault("batchSize", "1000"));
        final StructType schema = info.schema();
        SNSSinkOptions options = new SNSSinkOptions(
                info.options().get("region"),
                info.options().get("endpoint"),
                info.options().get("topicArn"),
                batchSize,
                schema.fieldIndex(VALUE_COLUMN_NAME),
                schema.getFieldIndex(MESSAGE_ATTRIBUTES_COLUMN_NAME).isEmpty() ? -1 : schema.fieldIndex(MESSAGE_ATTRIBUTES_COLUMN_NAME),
                schema.getFieldIndex(GROUP_ID_COLUMN_NAME).isEmpty() ? -1 : schema.fieldIndex(GROUP_ID_COLUMN_NAME),
                schema.getFieldIndex(DEDUP_ID_COLUMN_NAME).isEmpty() ? -1 : schema.fieldIndex(DEDUP_ID_COLUMN_NAME)
        );
        return new SNSSinkWrite(options);
    }
}
