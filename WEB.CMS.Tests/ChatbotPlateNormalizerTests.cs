using WEB.CMS.Chatbot.Services;

namespace WEB.CMS.Tests;

public class ChatbotPlateNormalizerTests
{
    [Theory]
    [InlineData("61C-123.45", "61C12345")]
    [InlineData(" 61c 12345 ", "61C12345")]
    [InlineData("61C/12345", "61C12345")]
    [InlineData("", "")]
    [InlineData(null, "")]
    [InlineData("abc", "ABC")]
    public void Normalize_strips_non_alphanumeric_and_uppercases(string? input, string expected)
    {
        Assert.Equal(expected, ChatbotPlateNormalizer.Normalize(input));
    }

    [Fact]
    public void Property_normalize_is_idempotent_and_alphanumeric_only()
    {
        var rng = new Random(42);
        for (var i = 0; i < 200; i++)
        {
            var raw = RandomPlate(rng);
            var once = ChatbotPlateNormalizer.Normalize(raw);
            var twice = ChatbotPlateNormalizer.Normalize(once);
            Assert.Equal(once, twice);
            Assert.True(once.All(char.IsLetterOrDigit));
            Assert.Equal(once, once.ToUpperInvariant());
        }
    }

    [Theory]
    [InlineData("0901234567", "4567", true)]
    [InlineData("090-123-4567", "4567", true)]
    [InlineData("0901234567", "0000", false)]
    public void PhoneLast4_match(string phone, string last4, bool expectMatch)
    {
        Assert.True(ChatbotPlateNormalizer.TryNormalizePhoneLast4(last4, out var normalized));
        Assert.Equal(expectMatch, ChatbotPlateNormalizer.PhoneEndsWithLast4(phone, normalized));
    }

    [Fact]
    public void PhoneLast4_rejects_non_four_digits()
    {
        Assert.False(ChatbotPlateNormalizer.TryNormalizePhoneLast4("12", out _));
        Assert.False(ChatbotPlateNormalizer.TryNormalizePhoneLast4("abcd", out _));
    }

    private static string RandomPlate(Random rng)
    {
        const string alphabet = "abcXYZ0123456789 -./_*";
        var len = rng.Next(0, 16);
        return new string(Enumerable.Range(0, len).Select(_ => alphabet[rng.Next(alphabet.Length)]).ToArray());
    }
}
