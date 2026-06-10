package com.fabiogouw.spark.awsmessaging.sns;

import com.amazonaws.services.sns.model.BatchResultErrorEntry;

import java.util.List;

public class SNSSinkBatchResultException extends RuntimeException {

    public SNSSinkBatchResultException(String message) {
        super(message);
    }

    public SNSSinkBatchResultException(String message, Throwable cause) {
        super(message, cause);
    }

    public static class Builder {
        private List<BatchResultErrorEntry> errors;

        public Builder withErrors(List<BatchResultErrorEntry> errors) {
            this.errors = errors;
            return this;
        }

        public SNSSinkBatchResultException build() {
            String[] failedMessages = errors.stream()
                    .map(BatchResultErrorEntry::getMessage)
                    .distinct()
                    .toArray(String[]::new);
            return new SNSSinkBatchResultException("Some messages failed to be sent to the SNS topic with the following errors: [" + String.join("; ", failedMessages) + "]");
        }
    }
}
