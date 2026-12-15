using AeroFlow.AgentGateway.Broker;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace AeroFlow.AgentGateway.Tests;

/// <summary>The gateway on Kestrel at a free local port, as it runs in production.</summary>
public sealed class GatewayHost : IAsyncDisposable
{
    public const string Token = "test-token";

    private readonly WebApplication _app;

    private GatewayHost(WebApplication app, Uri link)
    {
        _app = app;
        Link = link;
    }

    public Uri Link { get; }

    public Uri Check => new(Link, "?check=1");

    public bool BrokerConnected => _app.Services.GetRequiredService<BrokerConnection>().Current is not null;

    public static async Task<GatewayHost> StartAsync(string amqpUri, bool waitForBroker = true)
    {
        var app = GatewayApp.Build([], builder =>
        {
            builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Gateway:AmqpUri"] = amqpUri,
                ["Gateway:Token"] = Token,
            });
            builder.WebHost.UseUrls("http://127.0.0.1:0");
            builder.Logging.ClearProviders();
        });
        await app.StartAsync();

        var address = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
        var host = new GatewayHost(app, new Uri(new Uri(address.Replace("http://", "ws://")), "/agent/link"));
        if (waitForBroker)
        {
            await Eventually.TrueAsync(() => Task.FromResult(host.BrokerConnected), "the gateway connects to the broker");
        }

        return host;
    }

    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync();
        await _app.DisposeAsync();
    }
}
