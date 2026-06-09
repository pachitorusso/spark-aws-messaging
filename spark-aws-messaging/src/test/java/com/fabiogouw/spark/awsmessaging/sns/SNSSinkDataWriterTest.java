package com.fabiogouw.spark.awsmessaging.sns;

import com.amazonaws.services.sns.AmazonSNS;
import com.amazonaws.services.sns.model.BatchResultErrorEntry;
import com.amazonaws.services.sns.model.PublishBatchRequest;
import com.amazonaws.services.sns.model.PublishBatchResult;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.util.ArrayBasedMapData;
import org.apache.spark.sql.catalyst.util.GenericArrayData;
import org.apache.spark.unsafe.types.UTF8String;
import org.junit.jupiter.api.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.junit.MockitoJUnitRunner;
import scala.collection.JavaConverters;
import scala.collection.Seq;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@RunWith(MockitoJUnitRunner.class)
class SNSSinkDataWriterTest {

    private InternalRow createInternalRow(Object... values) {
        Seq<Object> x = JavaConverters.asScalaBuffer(new ArrayList<>(Arrays.asList(values))).toSeq();
        return InternalRow.fromSeq(x);
    }

    @Test
    void when_ProvidedLessRowsThanBatchSize_should_NotPublishBatch() throws IOException {
        AmazonSNS mockSns = mock(AmazonSNS.class);
        try (SNSSinkDataWriter sut = new SNSSinkDataWriter(1, 2, mockSns, 3, "arn:topic", 0, -1, -1, -1)) {
            sut.write(createInternalRow(UTF8String.fromString("x")));
        }
        verify(mockSns, times(0)).publishBatch(any(PublishBatchRequest.class));
    }

    @Test
    void when_ProvidedRowsEqualToBatchSize_should_PublishBatchOnce() throws IOException {
        int batchSize = 3;
        AmazonSNS mockSns = mock(AmazonSNS.class);
        when(mockSns.publishBatch(any(PublishBatchRequest.class))).thenReturn(new PublishBatchResult());
        try (SNSSinkDataWriter sut = new SNSSinkDataWriter(1, 2, mockSns, batchSize, "arn:topic", 0, -1, -1, -1)) {
            for (int i = 0; i < batchSize; i++) {
                sut.write(createInternalRow(UTF8String.fromString("x")));
            }
        }
        verify(mockSns, times(1)).publishBatch(any(PublishBatchRequest.class));
    }

    @Test
    void when_Committing_should_PublishRemainingBatchOnce() throws IOException {
        AmazonSNS mockSns = mock(AmazonSNS.class);
        when(mockSns.publishBatch(any(PublishBatchRequest.class))).thenReturn(new PublishBatchResult());
        try (SNSSinkDataWriter sut = new SNSSinkDataWriter(1, 2, mockSns, 3, "arn:topic", 0, -1, -1, -1)) {
            sut.write(createInternalRow(UTF8String.fromString("x")));
            sut.commit();
        }
        verify(mockSns, times(1)).publishBatch(any(PublishBatchRequest.class));
    }

    @Test
    void when_BatchSizeExceedsSnsLimit_should_CapAtTen() throws IOException {
        AmazonSNS mockSns = mock(AmazonSNS.class);
        when(mockSns.publishBatch(any(PublishBatchRequest.class))).thenReturn(new PublishBatchResult());
        try (SNSSinkDataWriter sut = new SNSSinkDataWriter(1, 2, mockSns, 1000, "arn:topic", 0, -1, -1, -1)) {
            for (int i = 0; i < 10; i++) {
                sut.write(createInternalRow(UTF8String.fromString("x")));
            }
        }
        // 10 rows flush exactly once because the effective batch is capped at 10
        verify(mockSns, times(1)).publishBatch(any(PublishBatchRequest.class));
    }

    @Test
    void when_PassingAGroupIdColumn_should_SetMessageGroupId() throws IOException {
        AmazonSNS mockSns = mock(AmazonSNS.class);
        when(mockSns.publishBatch(any(PublishBatchRequest.class))).thenReturn(new PublishBatchResult());
        try (SNSSinkDataWriter sut = new SNSSinkDataWriter(1, 2, mockSns, 1, "arn:topic", 0, -1, 1, -1)) {
            sut.write(createInternalRow(UTF8String.fromString("x"), UTF8String.fromString("group-1")));
        }
        ArgumentCaptor<PublishBatchRequest> captor = ArgumentCaptor.forClass(PublishBatchRequest.class);
        verify(mockSns).publishBatch(captor.capture());
        assertThat(captor.getValue().getPublishBatchRequestEntries().get(0).getMessageGroupId()).isEqualTo("group-1");
    }

    @Test
    void when_PassingADedupIdColumn_should_SetMessageDeduplicationId() throws IOException {
        AmazonSNS mockSns = mock(AmazonSNS.class);
        when(mockSns.publishBatch(any(PublishBatchRequest.class))).thenReturn(new PublishBatchResult());
        try (SNSSinkDataWriter sut = new SNSSinkDataWriter(1, 2, mockSns, 1, "arn:topic", 0, -1, -1, 1)) {
            sut.write(createInternalRow(UTF8String.fromString("x"), UTF8String.fromString("dedup-1")));
        }
        ArgumentCaptor<PublishBatchRequest> captor = ArgumentCaptor.forClass(PublishBatchRequest.class);
        verify(mockSns).publishBatch(captor.capture());
        assertThat(captor.getValue().getPublishBatchRequestEntries().get(0).getMessageDeduplicationId()).isEqualTo("dedup-1");
    }

    @Test
    void when_PassingAMessageAttributeColumn_should_SetMessageAttributes() throws IOException {
        AmazonSNS mockSns = mock(AmazonSNS.class);
        when(mockSns.publishBatch(any(PublishBatchRequest.class))).thenReturn(new PublishBatchResult());
        ArrayBasedMapData map = new ArrayBasedMapData(
                new GenericArrayData(Collections.singletonList("attribute-a")),
                new GenericArrayData(Collections.singletonList("attribute")));
        try (SNSSinkDataWriter sut = new SNSSinkDataWriter(1, 2, mockSns, 1, "arn:topic", 0, 1, -1, -1)) {
            sut.write(createInternalRow(UTF8String.fromString("x"), map));
        }
        ArgumentCaptor<PublishBatchRequest> captor = ArgumentCaptor.forClass(PublishBatchRequest.class);
        verify(mockSns).publishBatch(captor.capture());
        assertThat(captor.getValue().getPublishBatchRequestEntries().get(0)
                .getMessageAttributes().get("attribute-a").getStringValue()).isEqualTo("attribute");
    }

    @Test
    void when_PublishBatchReportsFailedEntries_should_ThrowException() {
        AmazonSNS mockSns = mock(AmazonSNS.class);
        PublishBatchResult failing = new PublishBatchResult()
                .withFailed(new BatchResultErrorEntry().withMessage("boom"));
        when(mockSns.publishBatch(any(PublishBatchRequest.class))).thenReturn(failing);
        SNSSinkDataWriter sut = new SNSSinkDataWriter(1, 2, mockSns, 1, "arn:topic", 0, -1, -1, -1);
        assertThatThrownBy(() -> sut.write(createInternalRow(UTF8String.fromString("x"))))
                .isInstanceOf(SNSSinkBatchResultException.class)
                .hasMessageContaining("boom");
    }
}
