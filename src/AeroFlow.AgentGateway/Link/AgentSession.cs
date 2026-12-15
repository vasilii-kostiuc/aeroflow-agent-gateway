using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text;
using AeroFlow.AgentGateway.Broker;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace AeroFlow.AgentGateway.Link;

/// <summary>
/// One connected agent. It has its own broker channel and lives as long as it:
/// the channel subscribes to agent_commands with prefetch 1 and acknowledges a
/// command only when the agent acks it, and the agent's events are published
/// through it with publisher confirms. When the connection ends the channel is
/// closed, and the broker returns an unacknowledged command to the queue.
/// </summary>
public sealed class AgentSession
{
    /// <summary>RFC 6455 has no code for it; 1013 Try Again Later is the registered one.</summary>
    public const WebSocketCloseStatus TryAgainLater = (WebSocketCloseStatus)1013;

    public const int MaxMessageBytes = 1024 * 1024;

    private static readonly TimeSpan SendTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan CloseTimeout = TimeSpan.FromSeconds(10);

    private readonly WebSocket _socket;
    private readonly BrokerLink _broker;
    private readonly ILogger _logger;
    private readonly SemaphoreSlim _sendLock = new(1, 1);
    // Cancelled when the connection is given up: a pending receive or send then
    // aborts the socket.
    private readonly CancellationTokenSource _abort = new();
    private readonly ConcurrentDictionary<ulong, byte> _unacked = new();
    private int _closing;

    public AgentSession(WebSocket socket, BrokerLink broker, ILogger logger)
    {
        _socket = socket;
        _broker = broker;
        _logger = logger;
    }

    public async Task RunAsync(CancellationToken gatewayStopping)
    {
        using var brokerLost = _broker.Lost.Register(() => BeginClose(TryAgainLater, "broker unavailable"));
        using var stopping = gatewayStopping.Register(() => BeginClose(WebSocketCloseStatus.EndpointUnavailable, "gateway stopping"));

        IChannel? channel = null;
        try
        {
            try
            {
                channel = await SubscribeAsync();
            }
            catch (Exception exception)
            {
                _logger.LogWarning("No broker channel for the agent ({Reason})", exception.GetBaseException().Message);
                BeginClose(TryAgainLater, "broker unavailable");
            }

            await ReceiveAsync(channel);
        }
        finally
        {
            // Closing the channel hands an unacknowledged command back to the queue.
            if (channel is not null)
            {
                await channel.DisposeAsync();
            }

            _abort.Dispose();
        }
    }

    private async Task<IChannel> SubscribeAsync()
    {
        var channel = await _broker.Connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));
        channel.ChannelShutdownAsync += (_, args) =>
        {
            if (args.Initiator != ShutdownInitiator.Application)
            {
                _logger.LogWarning("Broker channel of the agent closed ({Reason})", $"{args.ReplyCode} {args.ReplyText}");
                BeginClose(TryAgainLater, "broker channel closed");
            }

            return Task.CompletedTask;
        };

        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false);
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += (_, delivery) => ForwardCommandAsync(delivery);
        await channel.BasicConsumeAsync(AgentQueues.Commands, autoAck: false, consumer);

        return channel;
    }

    private async Task ForwardCommandAsync(BasicDeliverEventArgs delivery)
    {
        _unacked[delivery.DeliveryTag] = 0;
        try
        {
            await SendAsync(Protocol.Command(delivery.DeliveryTag, Encoding.UTF8.GetString(delivery.Body.Span)));
        }
        catch (Exception exception) when (exception is WebSocketException or OperationCanceledException or ObjectDisposedException)
        {
            // The connection is going away; the command returns to the queue with the channel.
            _logger.LogDebug("Command {DeliveryId} not sent ({Reason})", delivery.DeliveryTag, exception.Message);
        }
    }

    /// <summary>
    /// Reads the agent's messages until the connection closes. Without a channel it
    /// only waits for the agent to answer the close.
    /// </summary>
    private async Task ReceiveAsync(IChannel? channel)
    {
        var buffer = new byte[16 * 1024];
        using var message = new MemoryStream();
        try
        {
            while (true)
            {
                var result = await _socket.ReceiveAsync(buffer, _abort.Token);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    if (_socket.State == WebSocketState.CloseReceived)
                    {
                        await CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "");
                    }

                    return;
                }

                message.Write(buffer, 0, result.Count);
                if (message.Length > MaxMessageBytes)
                {
                    _logger.LogWarning("Agent message over {Limit} bytes, closing the connection", MaxMessageBytes);
                    BeginClose(WebSocketCloseStatus.MessageTooBig, "message too big");
                    return;
                }

                if (!result.EndOfMessage)
                {
                    continue;
                }

                var text = Encoding.UTF8.GetString(message.GetBuffer(), 0, (int)message.Length);
                message.SetLength(0);
                if (channel is not null && Volatile.Read(ref _closing) == 0)
                {
                    await HandleAsync(channel, text);
                }
            }
        }
        catch (Exception exception) when (exception is WebSocketException or OperationCanceledException)
        {
            // Dropped: no answer to ping in time, the network, or a close the agent never answered.
            _logger.LogInformation("Agent connection dropped ({Reason})", exception.Message);
        }
    }

    private async Task HandleAsync(IChannel channel, string text)
    {
        InboundFrame frame;
        try
        {
            frame = Protocol.Parse(text);
        }
        catch (FormatException exception)
        {
            _logger.LogWarning("Ignoring a message from the agent: {Reason}", exception.Message);
            return;
        }

        switch (frame)
        {
            case AckFrame ack:
                if (!_unacked.TryRemove(ack.DeliveryId, out _))
                {
                    _logger.LogWarning("Ack of unknown delivery {DeliveryId} ignored", ack.DeliveryId);
                    return;
                }

                try
                {
                    await channel.BasicAckAsync(ack.DeliveryId, multiple: false);
                }
                catch (Exception exception)
                {
                    // The channel is closing and the command will come again; the agent skips the repeat.
                    _logger.LogWarning("Ack of delivery {DeliveryId} not passed to the broker ({Reason})", ack.DeliveryId, exception.Message);
                }

                return;

            case EventFrame agentEvent:
                try
                {
                    // Returns once the broker has the event (publisher confirms).
                    await channel.BasicPublishAsync(
                        exchange: AgentQueues.Events,
                        routingKey: "",
                        mandatory: false,
                        basicProperties: new BasicProperties { DeliveryMode = DeliveryModes.Persistent, ContentType = "application/json" },
                        body: Encoding.UTF8.GetBytes(agentEvent.Body));
                }
                catch (Exception exception)
                {
                    // Not accepted: the agent repeats the event.
                    _logger.LogWarning("Event {MessageId} not accepted by the broker ({Reason})", agentEvent.MessageId, exception.Message);
                    return;
                }

                try
                {
                    await SendAsync(Protocol.EventAccepted(agentEvent.MessageId));
                }
                catch (Exception exception) when (exception is WebSocketException or OperationCanceledException or ObjectDisposedException)
                {
                    // The agent repeats the event, and playback takes the duplicate idempotently.
                    _logger.LogDebug("event_accepted {MessageId} not sent ({Reason})", agentEvent.MessageId, exception.Message);
                }

                return;
        }
    }

    private async Task SendAsync(string json)
    {
        await _sendLock.WaitAsync(_abort.Token);
        try
        {
            if (_socket.State != WebSocketState.Open)
            {
                throw new WebSocketException(WebSocketError.InvalidState, "The connection is closing.");
            }

            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(_abort.Token);
            timeout.CancelAfter(SendTimeout);
            await _socket.SendAsync(Encoding.UTF8.GetBytes(json), WebSocketMessageType.Text, endOfMessage: true, timeout.Token);
        }
        finally
        {
            _sendLock.Release();
        }
    }

    /// <summary>
    /// Sends the close with its reason and gives the agent time to answer it; the
    /// receive loop ends with the answer, or the connection is aborted.
    /// </summary>
    private void BeginClose(WebSocketCloseStatus status, string reason)
    {
        if (Interlocked.Exchange(ref _closing, 1) == 1)
        {
            return;
        }

        _ = Task.Run(async () =>
        {
            try
            {
                await CloseOutputAsync(status, reason);
                _abort.CancelAfter(CloseTimeout);
            }
            catch (ObjectDisposedException)
            {
                // The session has ended meanwhile.
            }
        });
    }

    private async Task CloseOutputAsync(WebSocketCloseStatus status, string reason)
    {
        try
        {
            await _sendLock.WaitAsync(_abort.Token);
        }
        catch (OperationCanceledException)
        {
            return;
        }

        try
        {
            if (_socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
            {
                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(_abort.Token);
                timeout.CancelAfter(SendTimeout);
                await _socket.CloseOutputAsync(status, reason, timeout.Token);
            }
        }
        catch (Exception exception) when (exception is WebSocketException or OperationCanceledException)
        {
            _logger.LogDebug("Close not sent ({Reason})", exception.Message);
        }
        finally
        {
            _sendLock.Release();
        }
    }
}
