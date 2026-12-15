using System.Net;
using System.Net.WebSockets;

namespace AeroFlow.AgentGateway.Tests;

[Collection(nameof(BrokerCollection))]
public sealed class AgentLinkTests : IAsyncLifetime
{
    private readonly BrokerFixture _broker;
    private GatewayHost _gateway = null!;

    public AgentLinkTests(BrokerFixture broker)
    {
        _broker = broker;
    }

    public async Task InitializeAsync()
    {
        _gateway = await GatewayHost.StartAsync(_broker.AmqpUri);
        await _broker.PurgeAsync();
    }

    public async Task DisposeAsync() => await _gateway.DisposeAsync();

    [Fact]
    public async Task Refuses_an_agent_without_the_token_or_with_a_wrong_one()
    {
        Assert.Equal(HttpStatusCode.Unauthorized, await TestAgent.RefusalAsync(_gateway.Link, token: null));
        Assert.Equal(HttpStatusCode.Unauthorized, await TestAgent.RefusalAsync(_gateway.Link, token: "wrong"));
        Assert.Equal(0u, await _broker.CommandConsumersAsync());
    }

    [Fact]
    public async Task Forwards_one_command_at_a_time_and_lets_the_broker_forget_it_on_the_agents_ack()
    {
        await using var agent = await TestAgent.ConnectAsync(_gateway.Link);
        await _broker.PublishCommandAsync("""{"command":"audio.play_sequence","n":1}""");
        await _broker.PublishCommandAsync("""{"command":"audio.play_sequence","n":2}""");

        var first = await agent.ReceiveAsync();
        Assert.Equal("command", first.GetProperty("type").GetString());
        Assert.Equal("""{"command":"audio.play_sequence","n":1}""", first.GetProperty("body").GetString());
        await agent.AssertNothingArrivesAsync();

        await agent.AckAsync(first.GetProperty("deliveryId").GetUInt64());
        var second = await agent.ReceiveAsync();
        Assert.Equal("""{"command":"audio.play_sequence","n":2}""", second.GetProperty("body").GetString());
        await agent.AckAsync(second.GetProperty("deliveryId").GetUInt64());

        await agent.DisposeAsync();
        await Eventually.TrueAsync(async () => await _broker.CommandConsumersAsync() == 0, "the agent's subscription is gone");
        Assert.Equal(0u, await _broker.ReadyCommandsAsync());
    }

    [Fact]
    public async Task Returns_an_unacknowledged_command_to_the_queue_when_the_agent_drops()
    {
        var agent = await TestAgent.ConnectAsync(_gateway.Link);
        await _broker.PublishCommandAsync("""{"command":"audio.play_sequence"}""");
        await agent.ReceiveAsync();

        agent.Drop();

        await using var next = await TestAgent.ConnectAsync(_gateway.Link);
        var again = await next.ReceiveAsync();
        Assert.Equal("""{"command":"audio.play_sequence"}""", again.GetProperty("body").GetString());
    }

    [Fact]
    public async Task Confirms_an_event_once_the_broker_has_it()
    {
        await using var agent = await TestAgent.ConnectAsync(_gateway.Link);

        await agent.SendEventAsync("m-1", """{"event":"audio.playback_completed","messageId":"m-1"}""");

        var accepted = await agent.ReceiveAsync();
        Assert.Equal("event_accepted", accepted.GetProperty("type").GetString());
        Assert.Equal("m-1", accepted.GetProperty("messageId").GetString());
        Assert.Equal("""{"event":"audio.playback_completed","messageId":"m-1"}""", await _broker.TakeEventAsync());
    }

    [Fact]
    public async Task Subscribes_to_commands_only_while_an_agent_is_connected()
    {
        Assert.Equal(0u, await _broker.CommandConsumersAsync());

        var agent = await TestAgent.ConnectAsync(_gateway.Link);
        await Eventually.TrueAsync(async () => await _broker.CommandConsumersAsync() == 1, "the agent subscribes");

        await agent.DisposeAsync();
        await Eventually.TrueAsync(async () => await _broker.CommandConsumersAsync() == 0, "the subscription ends with the connection");
    }

    [Fact]
    public async Task A_check_connection_opens_and_closes_without_taking_commands()
    {
        await _broker.PublishCommandAsync("""{"command":"audio.play_sequence"}""");

        await using var check = await TestAgent.ConnectAsync(_gateway.Check);

        Assert.Equal(WebSocketCloseStatus.NormalClosure, await check.ClosedAsync());
        Assert.Equal(1u, await _broker.ReadyCommandsAsync());
        Assert.Equal(0u, await _broker.CommandConsumersAsync());
    }

    [Fact]
    public async Task Closes_agents_with_try_again_later_when_the_broker_is_lost_and_takes_them_back_after_reconnecting()
    {
        await using var agent = await TestAgent.ConnectAsync(_gateway.Link);

        await _broker.DropConnectionsAsync();

        Assert.Equal((WebSocketCloseStatus)1013, await agent.ClosedAsync());
        await Eventually.TrueAsync(() => Task.FromResult(_gateway.BrokerConnected), "the gateway reconnects to the broker");

        await using var back = await TestAgent.ConnectAsync(_gateway.Link);
        await _broker.PublishCommandAsync("""{"command":"audio.stop"}""");
        Assert.Equal("""{"command":"audio.stop"}""", (await back.ReceiveAsync()).GetProperty("body").GetString());
    }
}

public sealed class BrokerUnavailableTests
{
    [Fact]
    public async Task Answers_503_while_the_gateway_has_no_broker()
    {
        await using var gateway = await GatewayHost.StartAsync("amqp://guest:guest@127.0.0.1:1/", waitForBroker: false);

        Assert.Equal(HttpStatusCode.ServiceUnavailable, await TestAgent.RefusalAsync(gateway.Link, GatewayHost.Token));
        Assert.Equal(HttpStatusCode.Unauthorized, await TestAgent.RefusalAsync(gateway.Link, token: null));
    }
}
