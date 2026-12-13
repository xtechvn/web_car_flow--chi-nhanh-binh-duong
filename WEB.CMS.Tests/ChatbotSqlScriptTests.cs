namespace WEB.CMS.Tests;

public class ChatbotSqlScriptTests
{
    private static string ScriptsRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir != null)
        {
            var candidate = Path.Combine(dir.FullName, "Database", "Chatbot");
            if (Directory.Exists(candidate)) return candidate;
            // walk up from bin/Debug/net8.0 → repo root
            candidate = Path.Combine(dir.FullName, "..", "..", "..", "..", "Database", "Chatbot");
            candidate = Path.GetFullPath(candidate);
            if (Directory.Exists(candidate)) return candidate;
            dir = dir.Parent;
        }
        throw new DirectoryNotFoundException("Database/Chatbot not found");
    }

    [Fact]
    public void All_scripts_are_create_or_alter_parameterized_no_dynamic_sql()
    {
        var root = ScriptsRoot();
        var files = Directory.GetFiles(root, "*.sql").OrderBy(f => f).ToList();
        Assert.True(files.Count >= 10, $"Expected >=10 SQL files, found {files.Count}");

        foreach (var file in files)
        {
            var text = File.ReadAllText(file);
            var name = Path.GetFileName(file);

            if (name.StartsWith("00_") || name.StartsWith("10_"))
            {
                // helpers / role — still no dynamic SQL
                Assert.DoesNotContain("sp_executesql", text, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("EXEC(", text, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("EXECUTE(", text, StringComparison.OrdinalIgnoreCase);
                continue;
            }

            Assert.Contains("CREATE OR ALTER", text, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("@", text); // parameterized
            Assert.DoesNotContain("sp_executesql", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("EXEC(", text, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("NOLOCK", text, StringComparison.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public void Procedure_names_match_constants()
    {
        var root = ScriptsRoot();
        var text = string.Join("\n", Directory.GetFiles(root, "0*.sql").Select(File.ReadAllText));
        Assert.Contains("SP_Chatbot_DriverMyVehicle", text);
        Assert.Contains("SP_Chatbot_DriverQueuePosition", text);
        Assert.Contains("SP_Chatbot_DriverCallStatus", text);
        Assert.Contains("SP_Chatbot_DriverInspection", text);
        Assert.Contains("SP_Chatbot_InfoRegistrationRules", text);
        Assert.Contains("SP_Chatbot_TroughsBoard", text);
        Assert.Contains("SP_Chatbot_WeighingExceptions", text);
        Assert.Contains("SP_Chatbot_InspectionsExpiring", text);
        Assert.Contains("SP_Chatbot_ObdDaily", text);
    }
}
