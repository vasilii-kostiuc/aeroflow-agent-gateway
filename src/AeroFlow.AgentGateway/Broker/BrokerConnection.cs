using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace AeroFlow.AgentGateway.Broker;

/// <summary>An open broker connection and the token that fires when it is lost.</summary>
public sealed record BrokerLink(IConnection Connection, CancellationToken Lost);

/// <summary>
/// Holds the gateway's one connection to the broker and reconnects every 5 seconds
/// while the broker is unavailable. The client's automatic recovery is off: it
/// would bring channels back under the agents' open connections, while the gateway
/// closes those connections instead, so that an agent connection always has a
/// live channel and a subscriber on the queue behind it.
/// </summary>
public sealed class BrokerConnection : BackgroundService
{
    public static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(5);

    private readonly GatewayOptions _options;
    private readonly ILogger<BrokerConnection> _logger;
    private volatile BrokerLink? _current;

    public BrokerConnection(IOptions<GatewayOptions> options, ILogger<BrokerConnection> logger)
    {
        _options = options.Value;
        _logger = logger;
    }

    /// <summary>The open connection, or null while the broker is unavailable.</summary>
    public BrokerLink? Current => _current;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var factory = new ConnectionFactory
        {
            Uri = new Uri(_options.AmqpUri),
            ClientProvidedName = "aeroflow-agent-gateway",
            AutomaticRecoveryEnabled = false,
            TopologyRecoveryEnabled = false,
        };

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await using var connection = await factory.CreateConnectionAsync(stoppingToken);
                await DeclareQueuesAsync(connection, stoppingToken);
                await HoldAsync(connection, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception exception)
            {
                _logger.LogWarning(
                    "Broker {Host}:{Port} unavailable ({Reason}), retrying in {Delay}s",
                    factory.HostName, factory.Port, exception.GetBaseException().Message, RetryDelay.TotalSeconds);
            }

            try
            {
                await Task.Delay(RetryDelay, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }

    /// <summary>
    /// The gateway declares the agent's queues and the events exchange, as the agent
    /// did when it connected to the broker itself: whichever of the gateway and
    /// playback comes first, the queues exist.
    /// </summary>
    private static async Task DeclareQueuesAsync(IConnection connection, CancellationToken cancellationToken)
    {
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);
        await channel.QueueDeclareAsync(AgentQueues.Commands, durable: true, exclusive: false, autoDelete: false, cancellationToken: cancellationToken);
        await channel.QueueDeclareAsync(AgentQueues.Events, durable: true, exclusive: false, autoDelete: false, cancellationToken: cancellationToken);
        // Events go through the fanout exchange that playback's transport binds to the
        // queue, not through the default exchange: that one reaches every queue of the
        // vhost, and the agent's broker user has no write permission on it.
        await channel.ExchangeDeclareAsync(AgentQueues.Events, ExchangeType.Fanout, durable: true, cancellationToken: cancellationToken);
        await channel.QueueBindAsync(AgentQueues.Events, AgentQueues.Events, routingKey: "", cancellationToken: cancellationToken);
    }

    private async Task HoldAsync(IConnection connection, CancellationToken stoppingToken)
    {
        var closed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.ConnectionShutdownAsync += (_, args) =>
        {
            closed.TrySetResult(args.Exception?.GetBaseException().Message ?? $"{args.ReplyCode} {args.ReplyText}");
            return Task.CompletedTask;
        };
        if (!connection.IsOpen)
        {
            closed.TrySetResult(connection.CloseReason?.ToString() ?? "closed");
        }

        var lost = new CancellationTokenSource();
        _current = new BrokerLink(connection, lost.Token);
        _logger.LogInformation("Connected to the broker");
        try
        {
            var reason = await closed.Task.WaitAsync(stoppingToken);
            _logger.LogWarning("Broker connection lost ({Reason}), closing agent connections", reason);
        }
        finally
        {
            _current = null;
            // Not disposed: agent sessions may still be registering on the token.
            await lost.CancelAsync();
        }
    }
}
