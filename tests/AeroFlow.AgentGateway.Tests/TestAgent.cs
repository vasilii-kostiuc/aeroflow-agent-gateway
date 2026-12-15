using System.Net;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;

namespace AeroFlow.AgentGateway.Tests;

/// <summary>
/// The agent's side of the gateway protocol. A background pump reads every message,
/// so a test can wait for one with a timeout without aborting the connection.
/// </summary>
public sealed class TestAgent : IAsyncDisposable
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    private readonly ClientWebSocket _socket;
    private readonly Channel<JsonElement> _frames = Channel.CreateUnbounded<JsonElement>();
    private readonly TaskCompletionSource<WebSocketCloseStatus?> _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private TestAgent(ClientWebSocket socket)
    {
        _socket = socket;
        _ = PumpAsync();
    }

    public static async Task<TestAgent> ConnectAsync(Uri uri, string? token = GatewayHost.Token)
    {
        var socket = NewSocket(token);
        await socket.ConnectAsync(uri, CancellationToken.None);
        return new TestAgent(socket);
    }

    /// <summary>The HTTP status the gateway refused the connection with.</summary>
    public static async Task<HttpStatusCode> RefusalAsync(Uri uri, string? token)
    {
        using var socket = NewSocket(token);
        await Assert.ThrowsAsync<WebSocketException>(() => socket.ConnectAsync(uri, CancellationToken.None));
        return socket.HttpStatusCode;
    }

    public async Task<JsonElement> ReceiveAsync()
    {
        using var timeout = new CancellationTokenSource(Wait);
        return await _frames.Reader.ReadAsync(timeout.Token);
    }

    /// <summary>Waits a little and confirms nothing arrived meanwhile.</summary>
    public async Task AssertNothingArrivesAsync()
    {
        await Task.Delay(TimeSpan.FromMilliseconds(700));
        Assert.False(_frames.Reader.TryRead(out var frame), $"Unexpected message {frame}");
    }

    public async Task<WebSocketCloseStatus?> ClosedAsync() => await _closed.Task.WaitAsync(Wait);

    public Task AckAsync(ulong deliveryId) =>
        SendAsync($$"""{"type":"ack","deliveryId":{{deliveryId}}}""");

    public Task SendEventAsync(string messageId, string body) =>
        SendAsync(JsonSerializer.Serialize(new { type = "event", messageId, body }));

    public Task SendAsync(string json) =>
        _socket.SendAsync(Encoding.UTF8.GetBytes(json), WebSocketMessageType.Text, endOfMessage: true, CancellationToken.None);

    /// <summary>The connection vanishes without a close, as when the agent's process dies.</summary>
    public void Drop() => _socket.Abort();

    public async ValueTask DisposeAsync()
    {
        if (_socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
        {
            using var timeout = new CancellationTokenSource(Wait);
            await _socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "", timeout.Token);
            await _closed.Task.WaitAsync(Wait);
        }

        _socket.Dispose();
    }

    private static ClientWebSocket NewSocket(string? token)
    {
        var socket = new ClientWebSocket();
        socket.Options.CollectHttpResponseDetails = true;
        if (token is not null)
        {
            socket.Options.SetRequestHeader("Authorization", $"Bearer {token}");
        }

        return socket;
    }

    private async Task PumpAsync()
    {
        var buffer = new byte[64 * 1024];
        try
        {
            while (true)
            {
                using var message = new MemoryStream();
                WebSocketReceiveResult result;
                do
                {
                    result = await _socket.ReceiveAsync(buffer, CancellationToken.None);
                    message.Write(buffer, 0, result.Count);
                }
                while (!result.EndOfMessage);

                if (result.MessageType == WebSocketMessageType.Close)
                {
                    _closed.TrySetResult(result.CloseStatus);
                    return;
                }

                using var document = JsonDocument.Parse(message.ToArray());
                await _frames.Writer.WriteAsync(document.RootElement.Clone());
            }
        }
        catch (Exception exception) when (exception is WebSocketException or ObjectDisposedException)
        {
            _closed.TrySetResult(null);
        }
    }
}
