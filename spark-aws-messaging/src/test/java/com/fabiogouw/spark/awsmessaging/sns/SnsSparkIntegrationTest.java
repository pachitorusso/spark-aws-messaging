package com.fabiogouw.spark.awsmessaging.sns;

import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.client.builder.AwsClientBuilder;
import com.amazonaws.services.sns.AmazonSNS;
import com.amazonaws.services.sns.AmazonSNSClientBuilder;
import com.amazonaws.services.sns.model.CreateTopicRequest;
import com.amazonaws.services.sns.model.SubscribeRequest;
import com.amazonaws.services.sqs.AmazonSQS;
import com.amazonaws.services.sqs.AmazonSQSClientBuilder;
import com.amazonaws.services.sqs.model.CreateQueueRequest;
import com.amazonaws.services.sqs.model.GetQueueAttributesRequest;
import com.amazonaws.services.sqs.model.Message;
import com.amazonaws.services.sqs.model.ReceiveMessageRequest;
import com.amazonaws.services.sqs.model.ReceiveMessageResult;
import org.apache.commons.lang3.ArrayUtils;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.testcontainers.containers.localstack.LocalStackContainer.Service.SNS;
import static org.testcontainers.containers.localstack.LocalStackContainer.Service.SQS;

public abstract class SnsSparkIntegrationTest {

    private static final Network network = Network.newNetwork();
    private static final String libSparkAWSMessaging = "spark-aws-messaging-1.1.1.jar";
    private static final String libAWSJavaSdkCore = "aws-java-sdk-core-1.12.470.jar";
    private static final String libAWSJavaSdkSns = "aws-java-sdk-sns-1.12.470.jar";

    @Container
    private final GenericContainer spark;
    @Container
    private final LocalStackContainer localstack;

    public SnsSparkIntegrationTest(String sparkImage) {
        spark = new GenericContainer(DockerImageName.parse(sparkImage))
                .withCopyFileToContainer(MountableFile.forHostPath("build/resources/test/.", 0777), "/tmp/")
                .withCopyFileToContainer(MountableFile.forHostPath("build/libs/" + libSparkAWSMessaging, 0555), "/tmp/")
                .withCopyFileToContainer(MountableFile.forHostPath("build/libs/deps/" + libAWSJavaSdkCore, 0555), "/tmp/")
                .withCopyFileToContainer(MountableFile.forHostPath("build/libs/deps/" + libAWSJavaSdkSns, 0555), "/tmp/")
                .withNetwork(network)
                .withEnv("AWS_ACCESS_KEY_ID", "test")
                .withEnv("AWS_SECRET_ACCESS_KEY", "test")
                .withEnv("AWS_REGION", "us-east-1")
                .withEnv("HOME", "/tmp")
                .withCommand("sleep", "infinity");
        localstack = new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.4.0"))
                .withNetwork(network)
                .withNetworkAliases("localstack")
                .withEnv("SQS_ENDPOINT_STRATEGY", "off")
                .withServices(SNS, SQS);
    }

    private AmazonSNS snsClient() {
        return AmazonSNSClientBuilder.standard()
                .withEndpointConfiguration(new AwsClientBuilder.EndpointConfiguration(
                        localstack.getEndpointOverride(SNS).toString(), localstack.getRegion()))
                .withCredentials(new AWSStaticCredentialsProvider(
                        new BasicAWSCredentials(localstack.getAccessKey(), localstack.getSecretKey())))
                .build();
    }

    private AmazonSQS sqsClient() {
        return AmazonSQSClientBuilder.standard()
                .withEndpointConfiguration(new AwsClientBuilder.EndpointConfiguration(
                        localstack.getEndpointOverride(SQS).toString(), localstack.getRegion()))
                .withCredentials(new AWSStaticCredentialsProvider(
                        new BasicAWSCredentials(localstack.getAccessKey(), localstack.getSecretKey())))
                .build();
    }

    // Returns { topicArn, queueUrl }. queueUrl is host-accessible (created via the host sqs client).
    private String[] createTopicWithSubscribedQueue(AmazonSNS sns, AmazonSQS sqs, boolean isFifo) {
        String topicName = "my-test-topic" + (isFifo ? ".fifo" : "");
        CreateTopicRequest topicReq = new CreateTopicRequest(topicName);
        if (isFifo) {
            Map<String, String> attrs = new HashMap<>();
            attrs.put("FifoTopic", "true");
            attrs.put("ContentBasedDeduplication", "false");
            topicReq.setAttributes(attrs);
        }
        String topicArn = sns.createTopic(topicReq).getTopicArn();

        String queueName = "my-test-queue" + (isFifo ? ".fifo" : "");
        CreateQueueRequest queueReq = new CreateQueueRequest(queueName);
        if (isFifo) {
            Map<String, String> qattrs = new HashMap<>();
            qattrs.put("FifoQueue", "true");
            qattrs.put("ContentBasedDeduplication", "true");
            queueReq.setAttributes(qattrs);
        }
        // With SQS_ENDPOINT_STRATEGY=off, LocalStack returns queue URLs using its in-network
        // alias host ("localstack:4566"), which is not resolvable from the host JVM. Translate
        // it to the host-accessible host:mappedPort before using it on the host side.
        String queueUrl = sqs.createQueue(queueReq).getQueueUrl()
                .replace("localstack", localstack.getHost())
                .replace("4566", localstack.getMappedPort(4566).toString());
        String queueArn = sqs.getQueueAttributes(
                        new GetQueueAttributesRequest(queueUrl).withAttributeNames("QueueArn"))
                .getAttributes().get("QueueArn");

        Map<String, String> subAttrs = new HashMap<>();
        subAttrs.put("RawMessageDelivery", "true");
        sns.subscribe(new SubscribeRequest()
                .withTopicArn(topicArn)
                .withProtocol("sqs")
                .withEndpoint(queueArn)
                .withAttributes(subAttrs)
                .withReturnSubscriptionArn(true));
        return new String[]{ topicArn, queueUrl };
    }

    private ExecResult execSparkJob(String script, String... args) throws Exception {
        String[] command = ArrayUtils.addAll(new String[]{"/opt/spark/bin/spark-submit",
                "--jars",
                "/tmp/" + libSparkAWSMessaging + ",/tmp/" + libAWSJavaSdkCore + ",/tmp/" + libAWSJavaSdkSns,
                "--master", "local",
                script}, args);
        ExecResult result = spark.execInContainer(command);
        System.out.println(result.getStdout());
        System.out.println(result.getStderr());
        return result;
    }

    private List<Message> pollMessages(AmazonSQS sqs, String queueUrl, int expectedAtLeast) {
        List<Message> all = new ArrayList<>();
        for (int attempt = 0; attempt < 10 && all.size() < expectedAtLeast; attempt++) {
            ReceiveMessageResult r = sqs.receiveMessage(new ReceiveMessageRequest(queueUrl)
                    .withMaxNumberOfMessages(10)
                    .withWaitTimeSeconds(2)
                    .withAttributeNames("All")
                    .withMessageAttributeNames("All"));
            all.addAll(r.getMessages());
        }
        return all;
    }

    @Test
    void when_DataframeContainsValueColumn_should_PublishToSnsAndArriveInSubscribedQueue() throws Exception {
        AmazonSNS sns = snsClient();
        AmazonSQS sqs = sqsClient();
        String[] arns = createTopicWithSubscribedQueue(sns, sqs, false);
        ExecResult result = execSparkJob("/tmp/sns_write.py", "/tmp/sample.txt", "http://localstack:4566", arns[0]);
        assertThat(result.getExitCode()).as("Spark job should execute with no errors").isZero();
        List<Message> messages = pollMessages(sqs, arns[1], 1);
        assertThat(messages).isNotEmpty();
        assertThat(messages.get(0).getBody()).isEqualTo("my message body");
    }

    @Test
    void when_DataframeContainsMultipleLines_should_PublishAllMessages() throws Exception {
        AmazonSNS sns = snsClient();
        AmazonSQS sqs = sqsClient();
        String[] arns = createTopicWithSubscribedQueue(sns, sqs, false);
        ExecResult result = execSparkJob("/tmp/sns_write.py", "/tmp/multiline_sample.txt", "http://localstack:4566", arns[0]);
        assertThat(result.getExitCode()).isZero();
        List<Message> messages = pollMessages(sqs, arns[1], 10);
        assertThat(messages).size().isEqualTo(10);
    }

    @Test
    void when_DataframeContainsMsgAttributesColumn_should_PublishWithMessageAttributes() throws Exception {
        AmazonSNS sns = snsClient();
        AmazonSQS sqs = sqsClient();
        String[] arns = createTopicWithSubscribedQueue(sns, sqs, false);
        ExecResult result = execSparkJob("/tmp/sns_write_with_msgattribs.py", "http://localstack:4566", arns[0]);
        assertThat(result.getExitCode()).isZero();
        List<Message> messages = pollMessages(sqs, arns[1], 1);
        assertThat(messages).isNotEmpty();
        assertThat(messages.get(0).getMessageAttributes().get("attribute-a").getStringValue()).isEqualTo("1000");
        assertThat(messages.get(0).getMessageAttributes().get("attribute-b").getStringValue()).isEqualTo("2000");
    }

    @Test
    void when_DataframeContainsGroupIdAndDedupId_should_PublishToFifoTopic() throws Exception {
        AmazonSNS sns = snsClient();
        AmazonSQS sqs = sqsClient();
        String[] arns = createTopicWithSubscribedQueue(sns, sqs, true);
        ExecResult result = execSparkJob("/tmp/sns_write_with_groupid.py", "http://localstack:4566", arns[0]);
        assertThat(result.getExitCode()).isZero();
        List<Message> messages = pollMessages(sqs, arns[1], 1);
        assertThat(messages).isNotEmpty();
        assertThat(messages.get(0).getAttributes()).containsKey("MessageGroupId");
    }
}
