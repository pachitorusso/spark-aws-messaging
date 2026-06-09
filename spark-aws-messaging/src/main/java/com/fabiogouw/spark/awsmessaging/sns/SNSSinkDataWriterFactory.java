package com.fabiogouw.spark.awsmessaging.sns;

import com.amazonaws.client.builder.AwsClientBuilder;
import com.amazonaws.services.sns.AmazonSNS;
import com.amazonaws.services.sns.AmazonSNSClientBuilder;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.write.DataWriter;
import org.apache.spark.sql.connector.write.DataWriterFactory;

public class SNSSinkDataWriterFactory implements DataWriterFactory {

    private final SNSSinkOptions options;

    public SNSSinkDataWriterFactory(SNSSinkOptions options) {
        this.options = options;
    }

    @Override
    public DataWriter<InternalRow> createWriter(int partitionId, long taskId) {
        final AmazonSNS sns = getAmazonSNS();
        return new SNSSinkDataWriter(partitionId,
                taskId,
                sns,
                options.getBatchSize(),
                options.getTopicArn(),
                options.getValueColumnIndex(),
                options.getMsgAttributesColumnIndex(),
                options.getGroupIdColumnIndex(),
                options.getDedupIdColumnIndex());
    }

    private AmazonSNS getAmazonSNS() {
        AmazonSNSClientBuilder clientBuilder = AmazonSNSClientBuilder.standard();
        if (!options.getEndpoint().isEmpty()) {
            AwsClientBuilder.EndpointConfiguration endpointConfiguration = new AwsClientBuilder.EndpointConfiguration(
                    options.getEndpoint(), options.getRegion());
            clientBuilder.withEndpointConfiguration(endpointConfiguration);
        } else {
            clientBuilder.withRegion(options.getRegion());
        }
        return clientBuilder.build();
    }
}
