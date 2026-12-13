using System.Text.Json;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using Messaging.Contracts;

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

using var sqs = CreateClient();
var queueUrl = (await sqs.CreateQueueAsync("orders")).QueueUrl;
Console.WriteLine("[SQS] Waiting for messages. Ctrl+C to exit.");

try
{
    while (!cts.IsCancellationRequested)
    {
        // Long polling (20s) avoids hammering the API with empty receives.
        var response = await sqs.ReceiveMessageAsync(new ReceiveMessageRequest
        {
            QueueUrl = queueUrl,
            MaxNumberOfMessages = 10,
            WaitTimeSeconds = 20
        }, cts.Token);

        foreach (var message in response.Messages)
        {
            try
            {
                var envelope = MessageEnvelope<OrderPlaced>.FromJson(message.Body);
                Console.WriteLine($"[SQS] Event {envelope.EventId} v{envelope.Version}: " +
                                  $"{envelope.Data.Customer} ordered {envelope.Data.Amount:C}");

                // Delete only after successful processing; otherwise it reappears after the visibility timeout.
                await sqs.DeleteMessageAsync(queueUrl, message.ReceiptHandle, cts.Token);
            }
            catch (JsonException ex)
            {
                // Not deleted: it becomes visible again and, with a redrive policy
                // (maxReceiveCount), SQS moves it to the dead-letter queue.
                Console.Error.WriteLine($"[SQS] Malformed message {message.MessageId}: {ex.Message}");
            }
        }
    }
}
catch (OperationCanceledException) { }

static IAmazonSQS CreateClient()
{
    var endpoint = Environment.GetEnvironmentVariable("AWS_ENDPOINT_URL");
    return string.IsNullOrEmpty(endpoint)
        ? new AmazonSQSClient()
        : new AmazonSQSClient(new BasicAWSCredentials("test", "test"),
                              new AmazonSQSConfig { ServiceURL = endpoint });
}
