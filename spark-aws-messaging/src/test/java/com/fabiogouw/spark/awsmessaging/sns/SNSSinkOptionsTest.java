package com.fabiogouw.spark.awsmessaging.sns;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class SNSSinkOptionsTest {

    @Test
    void when_NullableStringsAreNull_should_ApplyDefaults() {
        SNSSinkOptions sut = new SNSSinkOptions(null, null, null, 10, 0, -1, -1, -1);
        assertThat(sut.getRegion()).isEqualTo("us-east-1");
        assertThat(sut.getEndpoint()).isEmpty();
        assertThat(sut.getTopicArn()).isEmpty();
    }

    @Test
    void when_ValuesProvided_should_ExposeThemUnchanged() {
        SNSSinkOptions sut = new SNSSinkOptions("eu-west-1", "http://h:4566",
                "arn:aws:sns:eu-west-1:123:t", 7, 0, 1, 2, 3);
        assertThat(sut.getRegion()).isEqualTo("eu-west-1");
        assertThat(sut.getEndpoint()).isEqualTo("http://h:4566");
        assertThat(sut.getTopicArn()).isEqualTo("arn:aws:sns:eu-west-1:123:t");
        assertThat(sut.getBatchSize()).isEqualTo(7);
        assertThat(sut.getValueColumnIndex()).isEqualTo(0);
        assertThat(sut.getMsgAttributesColumnIndex()).isEqualTo(1);
        assertThat(sut.getGroupIdColumnIndex()).isEqualTo(2);
        assertThat(sut.getDedupIdColumnIndex()).isEqualTo(3);
    }
}
