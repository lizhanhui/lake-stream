import java.net.URI;
import java.util.Map;

import software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;

// Launched by clients.py with a validated, fixture-owned QueueUrl.
public final class Smoke {
    public static void main(String[] args) {
        var url = args[1];
        var body = "lake + 水\r\n<&>";
        var binary = SdkBytes.fromByteArray(new byte[]{0, (byte) 0xff});
        var attrs = Map.of(
            "sample", MessageAttributeValue.builder().dataType("Binary.raw").binaryValue(binary).build(),
            "price", MessageAttributeValue.builder().dataType("Number").stringValue("0001.2300").build(),
            "text", MessageAttributeValue.builder().dataType("String.test").stringValue(body).build());
        try (var sqs = SqsClient.builder().endpointOverride(URI.create(args[0]))
                .region(Region.of(System.getenv("AWS_REGION")))
                .credentialsProvider(EnvironmentVariableCredentialsProvider.create()).build()) {
            if (!url.equals(sqs.getQueueUrl(r -> r.queueName(args[2])).queueUrl())) {
                throw new AssertionError("different public origin on peer");
            }
            // Keep the default MessageMD5ChecksumInterceptor active on both calls.
            var sent = sqs.sendMessage(r -> r.queueUrl(url).messageBody(body).messageAttributes(attrs));
            var msg = sqs.receiveMessage(r -> r.queueUrl(url).messageAttributeNames("All")
                .waitTimeSeconds(10)).messages().get(0);
            if (!sent.messageId().equals(msg.messageId()) || !body.equals(msg.body())
                    || !binary.equals(msg.messageAttributes().get("sample").binaryValue())
                    || !"1.23".equals(msg.messageAttributes().get("price").stringValue())) {
                throw new AssertionError("message mismatch");
            }
            sqs.changeMessageVisibility(r -> r.queueUrl(url).receiptHandle(msg.receiptHandle()).visibilityTimeout(45));
            sqs.deleteMessage(r -> r.queueUrl(url).receiptHandle(msg.receiptHandle()));
        }
    }
}
