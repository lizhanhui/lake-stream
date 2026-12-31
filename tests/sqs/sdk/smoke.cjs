// Launched by clients.py, which validates the endpoint and the returned QueueUrl.
const assert = require("node:assert/strict");
const { SQSClient, GetQueueUrlCommand, SendMessageCommand, ReceiveMessageCommand,
        ChangeMessageVisibilityCommand, DeleteMessageCommand } = require("@aws-sdk/client-sqs");

async function main() {
  const [endpoint, QueueUrl, QueueName, useQueueUrl, version] = process.argv.slice(2);
  assert.equal(require("@aws-sdk/client-sqs/package.json").version, version);
  const client = new SQSClient({ region: process.env.AWS_REGION, endpoint,
                                 useQueueUrlAsEndpoint: useQueueUrl === "true" });
  const expected = new URL(useQueueUrl === "true" ? QueueUrl : endpoint);
  client.middlewareStack.add(
    (next, ctx) => async (args) => {
      const request = args.request;
      const target = ctx.commandName === "GetQueueUrlCommand" ? new URL(endpoint) : expected;
      assert.equal(request.hostname, target.hostname);
      assert.equal(String(request.port || ""), target.port);
      return next(args);
    },
    { step: "finalizeRequest", name: "assertIsolatedEndpoint" },
  );
  try {
    const resolved = await client.send(new GetQueueUrlCommand({ QueueName }));
    assert.equal(resolved.QueueUrl, QueueUrl);
    const MessageBody = "lake + 水\r\n<&>";
    const binary = Uint8Array.of(0, 255);
    const MessageAttributes = { sample: { DataType: "Binary.raw", BinaryValue: binary } };
    const sent = await client.send(new SendMessageCommand({ QueueUrl, MessageBody, MessageAttributes }));
    const result = await client.send(new ReceiveMessageCommand({
      QueueUrl, WaitTimeSeconds: 10, MessageAttributeNames: ["All"],
    }));
    const [msg] = result.Messages;
    assert.equal(sent.MessageId, msg.MessageId);
    assert.equal(msg.Body, MessageBody);
    assert.deepEqual([...msg.MessageAttributes.sample.BinaryValue], [...binary]);
    const handle = { QueueUrl, ReceiptHandle: msg.ReceiptHandle };
    await client.send(new ChangeMessageVisibilityCommand({ ...handle, VisibilityTimeout: 45 }));
    await client.send(new DeleteMessageCommand(handle));
  } finally {
    client.destroy();
  }
}

main().catch((error) => {
  console.error("JS SDK interoperability failed:", error.name);
  process.exitCode = 1;
});
