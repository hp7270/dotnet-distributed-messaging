using System.Text.Json;

namespace Messaging.Contracts;

/// <summary>Single set of JSON options shared by every producer and consumer (camelCase).</summary>
public static class MessagingJson
{
    public static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web);
}
