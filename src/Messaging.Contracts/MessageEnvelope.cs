using System.Text.Json;

namespace Messaging.Contracts;

/// <summary>
/// Metadata wrapper around every payload. Lets consumers route, version and trace
/// messages without knowing the payload type up front.
/// </summary>
public sealed record MessageEnvelope<T>(
    Guid EventId,
    string EventType,
    DateTimeOffset Timestamp,
    string Version,
    T Data)
{
    public const string CurrentVersion = "1.0";

    public static MessageEnvelope<T> Create(T data, string eventType) =>
        new(Guid.NewGuid(), eventType, DateTimeOffset.UtcNow, CurrentVersion, data);

    public string ToJson() => JsonSerializer.Serialize(this, MessagingJson.Options);

    /// <summary>Throws <see cref="JsonException"/> for malformed or incomplete messages.</summary>
    public static MessageEnvelope<T> FromJson(string json)
    {
        var envelope = JsonSerializer.Deserialize<MessageEnvelope<T>>(json, MessagingJson.Options);
        if (envelope is null || envelope.Data is null)
            throw new JsonException("Message body was empty or missing 'data'.");
        return envelope;
    }
}
