using WEB.CMS.Chatbot.Auth;
using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Tests;

public class ChatbotApiKeyAuthenticatorTests
{
    private static ChatbotApiOptions Options() => new()
    {
        HeaderName = "X-Api-Key",
        Keys =
        {
            new ChatbotApiKeyEntry
            {
                Name = "readonly",
                Key = "read-secret-key-001",
                Permissions = { "read" },
                IsEnabled = true
            },
            new ChatbotApiKeyEntry
            {
                Name = "readwrite",
                Key = "write-secret-key-002",
                Permissions = { "read", "write" },
                IsEnabled = true
            },
            new ChatbotApiKeyEntry
            {
                Name = "disabled",
                Key = "disabled-key-003",
                Permissions = { "read", "write" },
                IsEnabled = false
            }
        }
    };

    [Fact]
    public void Missing_key_is_unauthorized()
    {
        var result = ChatbotApiKeyAuthenticator.Authenticate(Options(), null, ChatbotPermission.Read);
        Assert.False(result.Success);
        Assert.Equal("UNAUTHORIZED", result.FailureCode);
    }

    [Fact]
    public void Wrong_key_is_unauthorized()
    {
        var result = ChatbotApiKeyAuthenticator.Authenticate(Options(), "nope", ChatbotPermission.Read);
        Assert.False(result.Success);
        Assert.Equal("UNAUTHORIZED", result.FailureCode);
    }

    [Fact]
    public void Read_key_can_read()
    {
        var result = ChatbotApiKeyAuthenticator.Authenticate(Options(), "read-secret-key-001", ChatbotPermission.Read);
        Assert.True(result.Success);
        Assert.Equal("readonly", result.KeyName);
    }

    [Fact]
    public void Read_key_cannot_write()
    {
        var result = ChatbotApiKeyAuthenticator.Authenticate(Options(), "read-secret-key-001", ChatbotPermission.Write);
        Assert.False(result.Success);
        Assert.Equal("FORBIDDEN", result.FailureCode);
        Assert.Equal("readonly", result.KeyName);
    }

    [Fact]
    public void Write_key_can_read_and_write()
    {
        var read = ChatbotApiKeyAuthenticator.Authenticate(Options(), "write-secret-key-002", ChatbotPermission.Read);
        var write = ChatbotApiKeyAuthenticator.Authenticate(Options(), "write-secret-key-002", ChatbotPermission.Write);
        Assert.True(read.Success);
        Assert.True(write.Success);
        Assert.Equal("readwrite", write.KeyName);
    }

    [Fact]
    public void Disabled_key_is_rejected()
    {
        var result = ChatbotApiKeyAuthenticator.Authenticate(Options(), "disabled-key-003", ChatbotPermission.Read);
        Assert.False(result.Success);
        Assert.Equal("UNAUTHORIZED", result.FailureCode);
    }

    [Fact]
    public void Empty_keys_config_is_auth_not_configured()
    {
        var result = ChatbotApiKeyAuthenticator.Authenticate(new ChatbotApiOptions(), "any", ChatbotPermission.Read);
        Assert.False(result.Success);
        Assert.Equal("AUTH_NOT_CONFIGURED", result.FailureCode);
    }

    [Fact]
    public void HasPermission_write_implies_read()
    {
        Assert.True(ChatbotApiKeyAuthenticator.HasPermission(new[] { "write" }, ChatbotPermission.Read));
        Assert.True(ChatbotApiKeyAuthenticator.HasPermission(new[] { "write" }, ChatbotPermission.Write));
        Assert.False(ChatbotApiKeyAuthenticator.HasPermission(new[] { "read" }, ChatbotPermission.Write));
    }
}
