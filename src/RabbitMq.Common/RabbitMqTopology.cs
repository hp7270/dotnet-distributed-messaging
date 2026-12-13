using RabbitMQ.Client;

namespace RabbitMq.Common;

/// <summary>
/// One place that defines the broker topology. Producer and consumer both call
/// <see cref="DeclareAsync"/>, so their declarations can never drift apart
/// (a mismatch in queue arguments makes RabbitMQ reject the declaration).
///
///   producer --(order.placed)--> [orders.exchange: direct] --> orders.placed.queue
///                                                                   |  nack(requeue:false)
///                                                                   v
///                          [orders.dlx: direct] --(order.placed.dead)--> orders.placed.dlq
/// </summary>
public static class RabbitMqTopology
{
    public const string Exchange = "orders.exchange";
    public const string RoutingKey = "order.placed";
    public const string Queue = "orders.placed.queue";

    public const string DeadLetterExchange = "orders.dlx";
    public const string DeadLetterRoutingKey = "order.placed.dead";
    public const string DeadLetterQueue = "orders.placed.dlq";

    public static ConnectionFactory CreateFactory() => new()
    {
        HostName = Environment.GetEnvironmentVariable("RABBITMQ_HOST") ?? "localhost",
        UserName = Environment.GetEnvironmentVariable("RABBITMQ_USER") ?? "guest",
        Password = Environment.GetEnvironmentVariable("RABBITMQ_PASSWORD") ?? "guest"
    };

    public static async Task DeclareAsync(IChannel channel, CancellationToken cancellationToken = default)
    {
        // 1) Dead-letter side first, so it exists before the main queue points at it.
        await channel.ExchangeDeclareAsync(DeadLetterExchange, ExchangeType.Direct,
            durable: true, autoDelete: false, arguments: null, cancellationToken: cancellationToken);
        await channel.QueueDeclareAsync(DeadLetterQueue,
            durable: true, exclusive: false, autoDelete: false, arguments: null, cancellationToken: cancellationToken);
        await channel.QueueBindAsync(DeadLetterQueue, DeadLetterExchange, DeadLetterRoutingKey,
            arguments: null, cancellationToken: cancellationToken);

        // 2) Main exchange + queue, wired to the DLX.
        await channel.ExchangeDeclareAsync(Exchange, ExchangeType.Direct,
            durable: true, autoDelete: false, arguments: null, cancellationToken: cancellationToken);

        var queueArgs = new Dictionary<string, object?>
        {
            ["x-dead-letter-exchange"] = DeadLetterExchange,
            ["x-dead-letter-routing-key"] = DeadLetterRoutingKey
        };
        await channel.QueueDeclareAsync(Queue,
            durable: true, exclusive: false, autoDelete: false, arguments: queueArgs, cancellationToken: cancellationToken);
        await channel.QueueBindAsync(Queue, Exchange, RoutingKey,
            arguments: null, cancellationToken: cancellationToken);
    }
}
