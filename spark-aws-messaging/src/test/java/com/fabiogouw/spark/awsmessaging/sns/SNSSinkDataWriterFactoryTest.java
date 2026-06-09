package com.fabiogouw.spark.awsmessaging.sns;

import com.amazonaws.client.builder.AwsClientBuilder;
import com.amazonaws.services.sns.AmazonSNS;
import com.amazonaws.services.sns.AmazonSNSClientBuilder;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.write.DataWriter;
import org.junit.jupiter.api.Test;
import org.junit.runner.RunWith;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@RunWith(MockitoJUnitRunner.class)
class SNSSinkDataWriterFactoryTest {

    @Test
    void when_CustomEndpointIsNotProvided_should_ConfigureRegionOnly() {
        AmazonSNS mockSns = mock(AmazonSNS.class);
        AmazonSNSClientBuilder mockBuilder = mock(AmazonSNSClientBuilder.class);
        when(mockBuilder.build()).thenReturn(mockSns);
        try (MockedStatic<AmazonSNSClientBuilder> utilities = Mockito.mockStatic(AmazonSNSClientBuilder.class)) {
            utilities.when(AmazonSNSClientBuilder::standard).thenReturn(mockBuilder);
            SNSSinkDataWriterFactory sut = new SNSSinkDataWriterFactory(
                    new SNSSinkOptions("us-east-1", null, "arn:aws:sns:us-east-1:123:t", 10, 0, -1, -1, -1));
            DataWriter<InternalRow> writer = sut.createWriter(0, 0);
            assertThat(writer).isNotNull();
            verify(mockBuilder, times(0)).withEndpointConfiguration(any(AwsClientBuilder.EndpointConfiguration.class));
            verify(mockBuilder, times(1)).withRegion(any(String.class));
        }
    }

    @Test
    void when_CustomEndpointIsProvided_should_ConfigureEndpoint() {
        AmazonSNS mockSns = mock(AmazonSNS.class);
        AmazonSNSClientBuilder mockBuilder = mock(AmazonSNSClientBuilder.class);
        when(mockBuilder.build()).thenReturn(mockSns);
        try (MockedStatic<AmazonSNSClientBuilder> utilities = Mockito.mockStatic(AmazonSNSClientBuilder.class)) {
            utilities.when(AmazonSNSClientBuilder::standard).thenReturn(mockBuilder);
            SNSSinkDataWriterFactory sut = new SNSSinkDataWriterFactory(
                    new SNSSinkOptions("us-east-1", "http://host:4566", "arn:aws:sns:us-east-1:123:t", 10, 0, -1, -1, -1));
            DataWriter<InternalRow> writer = sut.createWriter(0, 0);
            assertThat(writer).isNotNull();
            verify(mockBuilder, times(1)).withEndpointConfiguration(any(AwsClientBuilder.EndpointConfiguration.class));
        }
    }
}
