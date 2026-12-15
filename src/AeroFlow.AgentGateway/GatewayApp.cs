using AeroFlow.AgentGateway.Broker;
using AeroFlow.AgentGateway.Link;

namespace AeroFlow.AgentGateway;

/// <summary>
/// The gateway between agents and the broker (task 043): agents connect to it over
/// WebSocket on the server's HTTPS port, and it holds their side of agent_commands
/// and agent_events inside the server's network.
/// </summary>
public static class GatewayApp
{
    /// <param name="configure">Lets tests set the configuration and the address before the build.</param>
    public static WebApplication Build(string[] args, Action<WebApplicationBuilder>? configure = null)
    {
        var builder = WebApplication.CreateBuilder(args);
        builder.Services.AddOptions<GatewayOptions>()
            .BindConfiguration(GatewayOptions.Section)
            .Validate(options => options.Token.Length > 0, "Gateway:Token (AGENT_TOKEN) is required.")
            .ValidateOnStart();
        builder.Services.AddSingleton<BrokerConnection>();
        builder.Services.AddHostedService(provider => provider.GetRequiredService<BrokerConnection>());
        // Named explicitly: controllers are looked for in the entry assembly, and
        // under the tests that is the test host, not the gateway.
        builder.Services.AddControllers().AddApplicationPart(typeof(AgentLinkController).Assembly);
        configure?.Invoke(builder);

        var app = builder.Build();
        app.UseWebSockets();
        app.MapControllers();

        return app;
    }
}
