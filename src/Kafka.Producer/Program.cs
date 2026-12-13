using Confluent.Kafka;
using Messaging.Contracts;

const string Topic = "orders";

var config = new ProducerConfig
{
    BootstrapServers = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP") ?? "localhost:9092",
    Acks = Acks.All,            // wait for all in-sync replicas
    EnableIdempotence = true    // no duplicates on retry
};

using var producer = new ProducerBuilder<string, string>(config).Build();

for (var i = 1; i <= 10; i++)
{
    var envelope = MessageEnvelope<OrderPlaced>.Create(OrderPlaced.CreateSample(i), OrderPlaced.EventType);

    // Key = customer, so all orders of a customer land on the same partition (ordering).
    var result = await producer.ProduceAsync(Topic,
        new Message<string, string> { Key = envelope.Data.Customer, Value = envelope.ToJson() });

    Console.WriteLine($"[Kafka] Sent {envelope.EventType} {envelope.EventId} -> {result.TopicPartitionOffset}");
}

producer.Flush(TimeSpan.FromSeconds(10));
