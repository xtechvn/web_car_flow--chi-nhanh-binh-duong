using System.Security.Cryptography;
using System.Text;
using WEB.CMS.Chatbot.Services;

namespace WEB.CMS.Tests;

public class ChatbotSsoTokenSignerTests
{
    /// <summary>
    /// Shared golden vector — identical string must be hard-coded in the Python chatbot suite.
    /// secret: test-secret-0123456789abcdef0123456789abcdef
    /// payload: {"v":1,"sub":"42","name":"Test User","uname":"test","roles":["ADMIN"],"iat":1765900000,"exp":1765900120,"nonce":"00112233445566778899aabbccddeeff"}
    /// </summary>
    public const string GoldenToken =
        "eyJ2IjoxLCJzdWIiOiI0MiIsIm5hbWUiOiJUZXN0IFVzZXIiLCJ1bmFtZSI6InRlc3QiLCJyb2xlcyI6WyJBRE1JTiJdLCJpYXQiOjE3NjU5MDAwMDAsImV4cCI6MTc2NTkwMDEyMCwibm9uY2UiOiIwMDExMjIzMzQ0NTU2Njc3ODg5OWFhYmJjY2RkZWVmZiJ9.MzmWQExOUM_rlqF8u2cZIST6wS1OEc4ErYBIfU2CcNw";

    private const string GoldenSecret = "test-secret-0123456789abcdef0123456789abcdef";
    private const string GoldenPayloadJson =
        "{\"v\":1,\"sub\":\"42\",\"name\":\"Test User\",\"uname\":\"test\",\"roles\":[\"ADMIN\"],\"iat\":1765900000,\"exp\":1765900120,\"nonce\":\"00112233445566778899aabbccddeeff\"}";

    [Fact]
    public void Golden_vector_matches_hard_coded_token()
    {
        var payload = ChatbotSsoTokenSigner.BuildPayloadJson(
            sub: "42",
            name: "Test User",
            uname: "test",
            roles: new[] { "ADMIN" },
            iat: 1765900000,
            exp: 1765900120,
            nonce: "00112233445566778899aabbccddeeff");

        Assert.Equal(GoldenPayloadJson, payload);

        var token = ChatbotSsoTokenSigner.Sign(GoldenSecret, payload);
        Assert.Equal(GoldenToken, token);

        var token2 = ChatbotSsoTokenSigner.Sign(
            GoldenSecret, "42", "Test User", "test", new[] { "ADMIN" }, 1765900000,
            "00112233445566778899aabbccddeeff");
        Assert.Equal(GoldenToken, token2);
    }

    [Fact]
    public void Roles_array_empty_and_multi_serialize_compactly()
    {
        var empty = ChatbotSsoTokenSigner.BuildPayloadJson("1", "n", "u", Array.Empty<string>(), 1, 121, "aa");
        Assert.Contains("\"roles\":[]", empty);

        var multi = ChatbotSsoTokenSigner.BuildPayloadJson(
            "1", "n", "u", new[] { "ADMIN", "OPS" }, 1, 121, "aa");
        Assert.Contains("\"roles\":[\"ADMIN\",\"OPS\"]", multi);
        // roles must sit between uname and iat
        var unameIdx = multi.IndexOf("\"uname\"", StringComparison.Ordinal);
        var rolesIdx = multi.IndexOf("\"roles\"", StringComparison.Ordinal);
        var iatIdx = multi.IndexOf("\"iat\"", StringComparison.Ordinal);
        Assert.True(unameIdx < rolesIdx && rolesIdx < iatIdx);
    }

    [Fact]
    public void Base64url_has_no_padding_and_url_safe_alphabet()
    {
        var token = ChatbotSsoTokenSigner.Sign(
            GoldenSecret, "42", "Test User", "test", new[] { "ADMIN" }, 1765900000,
            "00112233445566778899aabbccddeeff");
        var parts = token.Split('.');
        Assert.Equal(2, parts.Length);
        Assert.DoesNotContain("=", parts[0]);
        Assert.DoesNotContain("=", parts[1]);
        Assert.DoesNotContain("+", token);
        Assert.DoesNotContain("/", token);

        // HMAC is over the base64url payload *string*, not raw JSON bytes
        var payloadB64 = parts[0];
        using var hmac = new HMACSHA256(Encoding.UTF8.GetBytes(GoldenSecret));
        var expectedSig = ChatbotSsoTokenSigner.ToBase64Url(
            hmac.ComputeHash(Encoding.UTF8.GetBytes(payloadB64)));
        Assert.Equal(expectedSig, parts[1]);
    }

    [Fact]
    public void Expiry_is_iat_plus_120()
    {
        const long iat = 1_700_000_000;
        var json = ChatbotSsoTokenSigner.BuildPayloadJson("1", "n", "u", null, iat, iat + 120, "aa");
        Assert.Contains("\"iat\":1700000000", json);
        Assert.Contains("\"exp\":1700000120", json);
        Assert.Equal(ChatbotSsoTokenSigner.TokenTtlSeconds, 120);
    }

    [Fact]
    public void Nonce_is_unique_128bit_hex()
    {
        var a = ChatbotSsoTokenSigner.CreateNonceHex();
        var b = ChatbotSsoTokenSigner.CreateNonceHex();
        Assert.Equal(32, a.Length);
        Assert.Equal(32, b.Length);
        Assert.Matches("^[0-9a-f]{32}$", a);
        Assert.Matches("^[0-9a-f]{32}$", b);
        Assert.NotEqual(a, b);

        var set = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < 64; i++)
            Assert.True(set.Add(ChatbotSsoTokenSigner.CreateNonceHex()));
    }

    [Theory]
    [InlineData(null, null)]
    [InlineData("", null)]
    [InlineData("   ", null)]
    [InlineData("relative", null)]
    [InlineData("//evil.example", null)]
    [InlineData("http://evil.example/", null)]
    [InlineData("/ok", "/ok")]
    [InlineData("/topics/123", "/topics/123")]
    [InlineData(" /chats ", "/chats")]
    public void Next_path_sanitizing(string? input, string? expected)
    {
        Assert.Equal(expected, ChatbotSsoTokenSigner.SanitizeNextPath(input));
    }

    [Fact]
    public void BuildRedirectUrl_omits_unsafe_next()
    {
        var url = ChatbotSsoTokenSigner.BuildRedirectUrl(
            "http://127.0.0.1:8000", GoldenToken, "//evil");
        Assert.Equal(
            "http://127.0.0.1:8000/auth/cms?token=" + Uri.EscapeDataString(GoldenToken),
            url);

        var withNext = ChatbotSsoTokenSigner.BuildRedirectUrl(
            "http://127.0.0.1:8000/", GoldenToken, "/home");
        Assert.Contains("next=" + Uri.EscapeDataString("/home"), withNext);
        Assert.StartsWith("http://127.0.0.1:8000/auth/cms?token=", withNext);
    }

    [Theory]
    [InlineData(null, false)]
    [InlineData("", false)]
    [InlineData("short", false)]
    [InlineData("1234567890123456789012345678901", false)] // 31
    [InlineData("12345678901234567890123456789012", true)] // 32
    [InlineData(GoldenSecret, true)]
    public void Secret_length_gate(string? secret, bool ok)
    {
        Assert.Equal(ok, ChatbotSsoTokenSigner.IsSecretConfigured(secret));
    }
}
