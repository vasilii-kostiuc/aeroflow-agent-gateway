namespace AeroFlow.AgentGateway.Broker;

/// <summary>
/// The broker side of the agent: the queues playback sends commands to and reads
/// events from. Their contracts belong to playback and the agent; the gateway only
/// moves message bodies between them and the agents' connections.
/// </summary>
public static class AgentQueues
{
    public const string Commands = "agent_commands";

    /// <summary>The events queue and the fanout exchange of the same name bound to it.</summary>
    public const string Events = "agent_events";
}
