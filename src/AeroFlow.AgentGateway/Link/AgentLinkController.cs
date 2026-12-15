using System.Net.WebSockets;
using System.Security.Cryptography;
using System.Text;
using AeroFlow.AgentGateway.Broker;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;

namespace AeroFlow.AgentGateway.Link;

/// <summary>
/// /agent/link — where agents connect over WebSocket with the agents' token.
/// Refusals are status codes the agent explains itself: 401 for the token, 503
/// while the gateway has no broker. ?check=1 is the agent's installation check: the
/// connection opens and closes at once, without a subscription, so a check next to
/// a working agent takes none of its commands.
/// </summary>
public sealed class AgentLinkController : ControllerBase
{
    public const string Path = "/agent/link";

    /// <summary>
    /// Ping every 15 seconds, and a connection that does not answer in 15 more is
    /// dropped: without the timeout a half-open connection (the agent's network gone
    /// behind NAT) would hold its command for good.
    /// </summary>
    public static readonly TimeSpan KeepAliveInterval = TimeSpan.FromSeconds(15);

    public static readonly TimeSpan KeepAliveTimeout = TimeSpan.FromSeconds(15);

    private static readonly TimeSpan CheckCloseTimeout = TimeSpan.FromSeconds(10);

    private readonly GatewayOptions _options;
    private readonly BrokerConnection _broker;
    private readonly IHostApplicationLifetime _lifetime;
    private readonly ILogger<AgentSession> _sessionLogger;

    public AgentLinkController(
        IOptions<GatewayOptions> options,
        BrokerConnection broker,
        IHostApplicationLifetime lifetime,
        ILogger<AgentSession> sessionLogger)
    {
        _options = options.Value;
        _broker = broker;
        _lifetime = lifetime;
        _sessionLogger = sessionLogger;
    }

    /// <summary>
    /// Any method, not only GET: a WebSocket over HTTP/2 opens with CONNECT. Returns
    /// Task, not an action result: after the upgrade there is no response to write.
    /// </summary>
    [Route(Path)]
    public async Task Connect()
    {
        if (!IsAuthorized(Request.Headers.Authorization.ToString(), _options.Token))
        {
            Response.Headers.WWWAuthenticate = "Bearer";
            Response.StatusCode = StatusCodes.Status401Unauthorized;
            return;
        }

        if (!HttpContext.WebSockets.IsWebSocketRequest)
        {
            Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var link = _broker.Current;
        if (link is null)
        {
            Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            return;
        }

        using var socket = await HttpContext.WebSockets.AcceptWebSocketAsync(new WebSocketAcceptContext
        {
            KeepAliveInterval = KeepAliveInterval,
            KeepAliveTimeout = KeepAliveTimeout,
        });

        if (Request.Query.ContainsKey("check"))
        {
            await CloseCheckAsync(socket);
            return;
        }

        var peer = Request.Headers["X-Forwarded-For"].FirstOrDefault() ?? HttpContext.Connection.RemoteIpAddress?.ToString();
        using (_sessionLogger.BeginScope("Agent {Peer} {Connection}", peer, HttpContext.Connection.Id))
        {
            _sessionLogger.LogInformation("Agent {Peer} connected", peer);
            await new AgentSession(socket, link, _sessionLogger).RunAsync(_lifetime.ApplicationStopping);
            _sessionLogger.LogInformation("Agent {Peer} disconnected", peer);
        }
    }

    public static bool IsAuthorized(string header, string token)
    {
        const string scheme = "Bearer ";
        if (token.Length == 0 || !header.StartsWith(scheme, StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        return CryptographicOperations.FixedTimeEquals(
            Encoding.UTF8.GetBytes(header[scheme.Length..].Trim()),
            Encoding.UTF8.GetBytes(token));
    }

    private static async Task CloseCheckAsync(WebSocket socket)
    {
        using var timeout = new CancellationTokenSource(CheckCloseTimeout);
        try
        {
            await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "check", timeout.Token);
        }
        catch (Exception exception) when (exception is WebSocketException or OperationCanceledException)
        {
            // The check has its answer already: the connection opened.
        }
    }
}
