using System.Text;
using System.Text.Json;

namespace AeroFlow.AgentGateway.Link;

/// <summary>A message from the agent.</summary>
public abstract record InboundFrame;

/// <summary>The agent has taken the command with this delivery id: the broker may forget it.</summary>
public sealed record AckFrame(ulong DeliveryId) : InboundFrame;

/// <summary>An event for agent_events; its body goes to the broker as is.</summary>
public sealed record EventFrame(string MessageId, string Body) : InboundFrame;

/// <summary>
/// The gateway's own protocol with the agent: JSON text messages with a "type"
/// field. Command and event bodies travel as strings, untouched, so the gateway
/// does not depend on the agent_commands and agent_events contracts. The agent
/// keeps its own copy of this protocol.
/// </summary>
public static class Protocol
{
    public const string CommandType = "command";
    public const string AckType = "ack";
    public const string EventType = "event";
    public const string EventAcceptedType = "event_accepted";

    /// <summary>A command from agent_commands, to be answered with an ack of the same delivery id.</summary>
    public static string Command(ulong deliveryId, string body) => Write(writer =>
    {
        writer.WriteString("type", CommandType);
        writer.WriteNumber("deliveryId", deliveryId);
        writer.WriteString("body", body);
    });

    /// <summary>The broker has the event with this message id: the agent stops repeating it.</summary>
    public static string EventAccepted(string messageId) => Write(writer =>
    {
        writer.WriteString("type", EventAcceptedType);
        writer.WriteString("messageId", messageId);
    });

    /// <exception cref="FormatException">Not a message of this protocol.</exception>
    public static InboundFrame Parse(string json)
    {
        try
        {
            using var document = JsonDocument.Parse(json);
            var root = document.RootElement;
            return String(root, "type") switch
            {
                AckType => new AckFrame(root.TryGetProperty("deliveryId", out var id) && id.TryGetUInt64(out var deliveryId)
                    ? deliveryId
                    : throw new FormatException("ack without a numeric \"deliveryId\".")),
                EventType => new EventFrame(String(root, "messageId"), String(root, "body")),
                var type => throw new FormatException($"Unknown message type \"{type}\"."),
            };
        }
        catch (Exception exception) when (exception is JsonException or InvalidOperationException)
        {
            throw new FormatException("Not a JSON object.", exception);
        }
    }

    private static string String(JsonElement root, string name) =>
        root.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String
            ? value.GetString()!
            : throw new FormatException($"Missing string \"{name}\".");

    private static string Write(Action<Utf8JsonWriter> body)
    {
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream))
        {
            writer.WriteStartObject();
            body(writer);
            writer.WriteEndObject();
        }

        return Encoding.UTF8.GetString(stream.ToArray());
    }
}
