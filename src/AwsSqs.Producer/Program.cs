using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using Messaging.Contracts;

using var sqs = CreateClient();
var queueUrl = (await sqs.CreateQueueAsync("orders")).QueueUrl; // idempotent

for (var i = 1; i <= 10; i++)
{
    var envelope = MessageEnvelope<OrderPlaced>.Create(OrderPlaced.CreateSample(i), OrderPlaced.EventType);

    await sqs.SendMessageAsync(new SendMessageRequest
    {
        QueueUrl = queueUrl,
        MessageBody = envelope.ToJson(),
        MessageAttributes =
        {
            ["EventType"] = new MessageAttributeValue { DataType = "String", StringValue = envelope.EventType }
        }
    });

    Console.WriteLine($"[SQS] Sent {envelope.EventType} {envelope.EventId}");
}

// With AWS_ENDPOINT_URL set (e.g. LocalStack) dummy credentials are used.
// Otherwise the default AWS credential/region chain applies (AWS_PROFILE, AWS_REGION, ...).
static IAmazonSQS CreateClient()
{
    var endpoint = Environment.GetEnvironmentVariable("AWS_ENDPOINT_URL");
    return string.IsNullOrEmpty(endpoint)
        ? new AmazonSQSClient()
        : new AmazonSQSClient(new BasicAWSCredentials("test", "test"),
                              new AmazonSQSConfig { ServiceURL = endpoint });
}
