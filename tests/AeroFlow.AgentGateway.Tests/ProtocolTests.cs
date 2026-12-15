using System.Text.Json;
using AeroFlow.AgentGateway.Link;

namespace AeroFlow.AgentGateway.Tests;

public sealed class ProtocolTests
{
    [Fact]
    public void A_command_carries_the_body_as_an_untouched_string()
    {
        using var frame = JsonDocument.Parse(Protocol.Command(7, """{"command":"audio.stop","jobId":"j"}"""));

        Assert.Equal("command", frame.RootElement.GetProperty("type").GetString());
        Assert.Equal(7ul, frame.RootElement.GetProperty("deliveryId").GetUInt64());
        Assert.Equal("""{"command":"audio.stop","jobId":"j"}""", frame.RootElement.GetProperty("body").GetString());
    }

    [Fact]
    public void Parses_the_agents_ack_and_event()
    {
        Assert.Equal(new AckFrame(42), Protocol.Parse("""{"type":"ack","deliveryId":42}"""));
        Assert.Equal(new EventFrame("m", "{}"), Protocol.Parse("""{"type":"event","messageId":"m","body":"{}"}"""));
    }

    [Theory]
    [InlineData("not json")]
    [InlineData("[]")]
    [InlineData("""{"type":"ack"}""")]
    [InlineData("""{"type":"event","messageId":"m"}""")]
    [InlineData("""{"type":"hello"}""")]
    public void Rejects_what_is_not_the_protocol(string json)
    {
        Assert.Throws<FormatException>(() => Protocol.Parse(json));
    }

    [Theory]
    [InlineData("Bearer secret", true)]
    [InlineData("bearer secret", true)]
    [InlineData("Bearer other", false)]
    [InlineData("secret", false)]
    [InlineData("", false)]
    public void Accepts_only_the_agents_token(string header, bool accepted)
    {
        Assert.Equal(accepted, AgentLinkController.IsAuthorized(header, "secret"));
    }
}
