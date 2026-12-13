using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Abstractions;
using Microsoft.AspNetCore.Mvc.Filters;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.Options;
using WEB.CMS.Chatbot.Auth;
using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Tests;

public class ChatbotApiKeyAuthenticatorTests
{
    private static ChatbotApiOptions CreateOptions(bool writesEnabled = true) => new()
    {
        HeaderName = "X-Api-Key",
        WritesEnabled = writesEnabled,
        Keys =
        {
            new ChatbotApiKeyEntry
            {
                Name = "driver-only",
                Key = "driver-secret-key-000",
                Permissions = { "driver" },
                IsEnabled = true
            },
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
        var result = ChatbotApiKeyAuthenticator.Authenticate(CreateOptions(), null, ChatbotPermission.Read);
        Assert.False(result.Success);
        Assert.Equal("UNAUTHORIZED", result.FailureCode);
    }

    [Fact]
    public void Wrong_key_is_unauthorized()
    {
        var result = ChatbotApiKeyAuthenticator.Authenticate(CreateOptions(), "nope", ChatbotPermission.Read);
        Assert.False(result.Success);
        Assert.Equal("UNAUTHORIZED", result.FailureCode);
    }

    [Fact]
    public void Read_key_can_read()
    {
        var result = ChatbotApiKeyAuthenticator.Authenticate(CreateOptions(), "read-secret-key-001", ChatbotPermission.Read);
        Assert.True(result.Success);
        Assert.Equal("readonly", result.KeyName);
    }

    [Fact]
    public void Read_key_cannot_write()
    {
        var result = ChatbotApiKeyAuthenticator.Authenticate(CreateOptions(), "read-secret-key-001", ChatbotPermission.Write);
        Assert.False(result.Success);
        Assert.Equal("FORBIDDEN", result.FailureCode);
        Assert.Equal("readonly", result.KeyName);
    }

    [Fact]
    public void Write_key_can_read_and_write()
    {
        var read = ChatbotApiKeyAuthenticator.Authenticate(CreateOptions(), "write-secret-key-002", ChatbotPermission.Read);
        var write = ChatbotApiKeyAuthenticator.Authenticate(CreateOptions(), "write-secret-key-002", ChatbotPermission.Write);
        Assert.True(read.Success);
        Assert.True(write.Success);
        Assert.Equal("readwrite", write.KeyName);
    }

    [Fact]
    public void Disabled_key_is_rejected()
    {
        var result = ChatbotApiKeyAuthenticator.Authenticate(CreateOptions(), "disabled-key-003", ChatbotPermission.Read);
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

    [Fact]
    public void Driver_key_can_access_driver_scope_only()
    {
        var driver = ChatbotApiKeyAuthenticator.Authenticate(CreateOptions(), "driver-secret-key-000", ChatbotPermission.Driver);
        var read = ChatbotApiKeyAuthenticator.Authenticate(CreateOptions(), "driver-secret-key-000", ChatbotPermission.Read);
        var write = ChatbotApiKeyAuthenticator.Authenticate(CreateOptions(), "driver-secret-key-000", ChatbotPermission.Write);
        Assert.True(driver.Success);
        Assert.False(read.Success);
        Assert.Equal("FORBIDDEN", read.FailureCode);
        Assert.False(write.Success);
    }

    [Fact]
    public void Read_and_write_keys_can_access_driver_scope()
    {
        Assert.True(ChatbotApiKeyAuthenticator.Authenticate(CreateOptions(), "read-secret-key-001", ChatbotPermission.Driver).Success);
        Assert.True(ChatbotApiKeyAuthenticator.Authenticate(CreateOptions(), "write-secret-key-002", ChatbotPermission.Driver).Success);
    }

    [Fact]
    public void WritesDisabled_filter_returns_404_before_auth()
    {
        var options = CreateOptions(writesEnabled: false);
        var filter = new ChatbotApiKeyAuthorizationFilter(
            ChatbotPermission.Write,
            Microsoft.Extensions.Options.Options.Create(options));

        var http = new DefaultHttpContext();
        http.Request.Headers["X-Api-Key"] = "write-secret-key-002";
        var actionContext = new ActionContext(http, new RouteData(), new ActionDescriptor());
        var authContext = new AuthorizationFilterContext(actionContext, new List<IFilterMetadata>());

        filter.OnAuthorization(authContext);

        var result = Assert.IsType<ObjectResult>(authContext.Result);
        Assert.Equal(404, result.StatusCode);
        var envelope = Assert.IsType<ChatbotApiEnvelope<object>>(result.Value);
        Assert.Equal("WRITES_DISABLED", envelope.Code);
    }

    [Fact]
    public void WritesEnabled_filter_allows_write_key()
    {
        var options = CreateOptions(writesEnabled: true);
        var filter = new ChatbotApiKeyAuthorizationFilter(
            ChatbotPermission.Write,
            Microsoft.Extensions.Options.Options.Create(options));

        var http = new DefaultHttpContext();
        http.Request.Headers["X-Api-Key"] = "write-secret-key-002";
        var actionContext = new ActionContext(http, new RouteData(), new ActionDescriptor());
        var authContext = new AuthorizationFilterContext(actionContext, new List<IFilterMetadata>());

        filter.OnAuthorization(authContext);

        Assert.Null(authContext.Result);
        Assert.Equal("readwrite", http.Items[ChatbotHttpContextKeys.ApiKeyName]);
    }
}
