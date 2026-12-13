using System.Text;
using Messaging.Contracts;
using RabbitMq.Common;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

await using var connection = await RabbitMqTopology.CreateFactory().CreateConnectionAsync();
await using var channel = await connection.CreateChannelAsync();
await RabbitMqTopology.DeclareAsync(channel);

// Back-pressure: at most 5 unacknowledged messages in flight for this consumer.
await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 5, global: false);

var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (_, ea) =>
{
    try
    {
        // Parsing is INSIDE the try: malformed or empty messages are rejected, never left unacked.
        var envelope = MessageEnvelope<OrderPlaced>.FromJson(Encoding.UTF8.GetString(ea.Body.Span));

        Console.WriteLine($"[RabbitMQ] Event {envelope.EventId} v{envelope.Version}: " +
                          $"{envelope.Data.Customer} ordered {envelope.Data.Amount:C}");

        await Task.Delay(500, cts.Token);   // simulate work

        await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
    }
    catch (OperationCanceledException) when (cts.IsCancellationRequested)
    {
        // Shutting down mid-work: leave unacked so the broker redelivers it.
    }
    catch (Exception ex)
    {
        // requeue:false + dead-letter args on the queue => message goes to orders.placed.dlq.
        Console.Error.WriteLine($"[RabbitMQ] Rejected -> DLQ: {ex.Message}");
        await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false);
    }
};

await channel.BasicConsumeAsync(RabbitMqTopology.Queue, autoAck: false, consumer);
Console.WriteLine($"[RabbitMQ] Consuming '{RabbitMqTopology.Queue}'. Ctrl+C to exit.");

try { await Task.Delay(Timeout.Infinite, cts.Token); } catch (OperationCanceledException) { }
