using System.Text;
using RabbitMQ.Client;
using Testcontainers.RabbitMq;

namespace AeroFlow.AgentGateway.Tests;

/// <summary>
/// A real broker for the whole test collection, and playback's side of it: what
/// playback would put into agent_commands and read from agent_events. Each helper
/// opens its own short connection, so dropping the broker's connections hits the
/// gateway only.
/// </summary>
public sealed class BrokerFixture : IAsyncLifetime
{
    public const string CommandsQueue = "agent_commands";
    public const string EventsQueue = "agent_events";

    private readonly RabbitMqContainer _container = new RabbitMqBuilder("rabbitmq:3.13-alpine").Build();

    public string AmqpUri => _container.GetConnectionString();

    public Task InitializeAsync() => _container.StartAsync();

    public Task DisposeAsync() => _container.DisposeAsync().AsTask();

    /// <summary>Closes every client connection, as a broker restart would.</summary>
    public async Task DropConnectionsAsync()
    {
        var result = await _container.ExecAsync(["rabbitmqctl", "close_all_connections", "test"]);
        Assert.Equal(0, result.ExitCode);
    }

    public Task PurgeAsync() => WithChannelAsync(async channel =>
    {
        await channel.QueuePurgeAsync(CommandsQueue);
        await channel.QueuePurgeAsync(EventsQueue);
    });

    public Task PublishCommandAsync(string body) => WithChannelAsync(channel =>
        channel.BasicPublishAsync("", CommandsQueue, Encoding.UTF8.GetBytes(body)).AsTask());

    public async Task<uint> ReadyCommandsAsync()
    {
        uint count = 0;
        await WithChannelAsync(async channel => count = (await channel.QueueDeclarePassiveAsync(CommandsQueue)).MessageCount);
        return count;
    }

    public async Task<uint> CommandConsumersAsync()
    {
        uint count = 0;
        await WithChannelAsync(async channel => count = (await channel.QueueDeclarePassiveAsync(CommandsQueue)).ConsumerCount);
        return count;
    }

    public async Task<string?> TakeEventAsync()
    {
        string? body = null;
        await WithChannelAsync(async channel =>
        {
            var message = await channel.BasicGetAsync(EventsQueue, autoAck: true);
            body = message is null ? null : Encoding.UTF8.GetString(message.Body.Span);
        });
        return body;
    }

    private async Task WithChannelAsync(Func<IChannel, Task> action)
    {
        var factory = new ConnectionFactory { Uri = new Uri(AmqpUri), AutomaticRecoveryEnabled = false };
        await using var connection = await factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        await action(channel);
    }
}

[CollectionDefinition(nameof(BrokerCollection))]
public sealed class BrokerCollection : ICollectionFixture<BrokerFixture>;
