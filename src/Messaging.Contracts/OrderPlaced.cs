namespace Messaging.Contracts;

/// <summary>The payload (the "Data" part of the envelope) used by every sample.</summary>
public sealed record OrderPlaced(Guid OrderId, string Customer, decimal Amount, DateTimeOffset PlacedAt)
{
    public const string EventType = "order.placed";

    public static OrderPlaced CreateSample(int i) =>
        new(Guid.NewGuid(), $"customer-{i}", Math.Round(10m + i * 7.5m, 2), DateTimeOffset.UtcNow);
}
