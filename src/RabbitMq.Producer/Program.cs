using System.Text;
using Messaging.Contracts;
using RabbitMq.Common;
using RabbitMQ.Client;

// Pass --poison to publish a malformed message every 5th send and watch it land in the DLQ.
var sendPoison = args.Contains("--poison");

await using var connection = await RabbitMqTopology.CreateFactory().CreateConnectionAsync();
await using var channel = await connection.CreateChannelAsync();
await RabbitMqTopology.DeclareAsync(channel);

for (var i = 1; i <= 10; i++)
{
    var envelope = MessageEnvelope<OrderPlaced>.Create(OrderPlaced.CreateSample(i), OrderPlaced.EventType);
    var json = sendPoison && i % 5 == 0 ? "{ this is not valid json" : envelope.ToJson();

    var props = new BasicProperties
    {
        Persistent = true,                       // survive broker restarts
        ContentType = "application/json",
        MessageId = envelope.EventId.ToString(),
        Type = envelope.EventType,
        Timestamp = new AmqpTimestamp(envelope.Timestamp.ToUnixTimeSeconds())
    };

    await channel.BasicPublishAsync(
        exchange: RabbitMqTopology.Exchange,
        routingKey: RabbitMqTopology.RoutingKey,
        mandatory: true,
        basicProperties: props,
        body: Encoding.UTF8.GetBytes(json));

    Console.WriteLine($"[RabbitMQ] Sent {envelope.EventType} {envelope.EventId}{(json != envelope.ToJson() ? " (POISON)" : "")}");
}
