namespace AeroFlow.AgentGateway;

/// <summary>
/// Gateway configuration: the "Gateway" section of appsettings.json, overridable
/// with environment variables (Gateway__AmqpUri, Gateway__Token).
/// </summary>
public sealed class GatewayOptions
{
    public const string Section = "Gateway";

    /// <summary>The broker inside the server's network, as the agent's broker user.</summary>
    public string AmqpUri { get; set; } = "amqp://guest:guest@localhost:5672/";

    /// <summary>The agents' token (AGENT_TOKEN of the installation), expected as a bearer token.</summary>
    public string Token { get; set; } = "";
}
