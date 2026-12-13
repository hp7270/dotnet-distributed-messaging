using System.Text.Json;
using Confluent.Kafka;
using Messaging.Contracts;

const string Topic = "orders";

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

var config = new ConsumerConfig
{
    BootstrapServers = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP") ?? "localhost:9092",
    GroupId = "orders-processor",
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = false     // commit manually after processing (at-least-once)
};

using var consumer = new ConsumerBuilder<string, string>(config).Build();
consumer.Subscribe(Topic);
Console.WriteLine("[Kafka] Waiting for messages. Ctrl+C to exit.");

try
{
    while (!cts.IsCancellationRequested)
    {
        var result = consumer.Consume(cts.Token);

        try
        {
            var envelope = MessageEnvelope<OrderPlaced>.FromJson(result.Message.Value);
            Console.WriteLine($"[Kafka] Event {envelope.EventId} v{envelope.Version}: " +
                              $"{envelope.Data.Customer} ordered {envelope.Data.Amount:C} @ {result.TopicPartitionOffset}");
        }
        catch (JsonException ex)
        {
            // Poison message: log and skip so it doesn't block the partition.
            // In production, publish it to an "orders.dlq" topic first.
            Console.Error.WriteLine($"[Kafka] Skipping malformed message @ {result.TopicPartitionOffset}: {ex.Message}");
        }

        consumer.Commit(result);
    }
}
catch (OperationCanceledException) { }
finally
{
    consumer.Close(); // leave the group cleanly
}
