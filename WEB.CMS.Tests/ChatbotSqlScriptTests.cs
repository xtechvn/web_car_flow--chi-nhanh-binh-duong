using System.Text.RegularExpressions;
using Entities.ViewModels.ObdConfig;

namespace WEB.CMS.Tests;

public class ChatbotSqlScriptTests
{
    /// <summary>
    /// Columns known for dbo.ObdConfig from CREATE TABLE (Scripts/obd_config.sql)
    /// and ObdConfigModel. PK is ObdId — there is no Id column.
    /// </summary>
    private static readonly HashSet<string> ObdConfigColumns = new(StringComparer.OrdinalIgnoreCase)
    {
        "ObdId", "Delivery", "NetWeight", "LoadingDate", "Version",
        "FileLoadingDate", "ShipToParty", "ShipToPartyName", "Material",
        "ItemDescription", "DeliveryQuantity", "Batch", "TotalWeight",
        "PurchasingDocument", "FileCreatedBy", "ShippingPoint",
        "GoodsMovementSts", "ActualGoodsMovementDate",
        "UserCreateID", "UserUpdateID", "CreateDate", "UpdateLast"
    };

    private static string ScriptsRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir != null)
        {
            var candidate = Path.Combine(dir.FullName, "Database", "Chatbot");
            if (Directory.Exists(candidate)) return candidate;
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
        // Deploy run order only: NN_*.sql (00–10). PROPOSAL_* index scripts are excluded.
        var files = Directory.GetFiles(root, "*.sql")
            .Where(f => Regex.IsMatch(Path.GetFileName(f), @"^\d{2}_"))
            .OrderBy(f => f)
            .ToList();
        Assert.True(files.Count >= 10, $"Expected >=10 numbered SQL files, found {files.Count}");

        foreach (var file in files)
        {
            var text = File.ReadAllText(file);
            var name = Path.GetFileName(file);

            if (name.StartsWith("00_") || name.StartsWith("10_"))
            {
                Assert.DoesNotContain("sp_executesql", text, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("EXEC(", text, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("EXECUTE(", text, StringComparison.OrdinalIgnoreCase);
                continue;
            }

            // 11–15 re-apply chatbot objects (helpers / driver / weights / unmask / audio)
            if (name.StartsWith("11_") || name.StartsWith("12_") || name.StartsWith("13_")
                || name.StartsWith("14_") || name.StartsWith("15_"))
            {
                Assert.Contains("CREATE OR ALTER", text, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("sp_executesql", text, StringComparison.OrdinalIgnoreCase);
                continue;
            }

            Assert.Contains("CREATE OR ALTER", text, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("@", text);
            Assert.DoesNotContain("sp_executesql", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("EXEC(", text, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("NOLOCK", text, StringComparison.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public void Proposal_index_script_is_labeled_and_not_in_run_order()
    {
        var root = ScriptsRoot();
        var proposal = Directory.GetFiles(root, "PROPOSAL*.sql").SingleOrDefault();
        Assert.NotNull(proposal);
        Assert.Contains("REQUIRES_OWNER_APPROVAL", Path.GetFileName(proposal), StringComparison.OrdinalIgnoreCase);
        var text = File.ReadAllText(proposal!);
        Assert.Contains("REQUIRES OWNER APPROVAL", text, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("CREATE NONCLUSTERED INDEX", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotMatch(@"^\d{2}_", Path.GetFileName(proposal!));
    }

    [Fact]
    public void Procedure_names_match_constants()
    {
        var root = ScriptsRoot();
        var text = string.Join("\n",
            Directory.GetFiles(root, "*.sql")
                .Where(f => Regex.IsMatch(Path.GetFileName(f), @"^\d{2}_"))
                .Select(File.ReadAllText));
        Assert.Contains("SP_Chatbot_DriverMyVehicle", text);
        Assert.Contains("SP_Chatbot_DriverQueuePosition", text);
        Assert.Contains("SP_Chatbot_DriverCallStatus", text);
        Assert.Contains("SP_Chatbot_DriverInspection", text);
        Assert.Contains("SP_Chatbot_InfoRegistrationRules", text);
        Assert.Contains("SP_Chatbot_TroughsBoard", text);
        Assert.Contains("SP_Chatbot_WeighingExceptions", text);
        Assert.Contains("SP_Chatbot_InspectionsExpiring", text);
        Assert.Contains("SP_Chatbot_ObdDaily", text);
        Assert.Contains("SP_Chatbot_VehicleWeights", text);
        Assert.Contains("SP_Chatbot_VehicleObdNetBatch", text);
        Assert.Contains("SP_Chatbot_VehiclePhonesBatch", text);
        Assert.Contains("SP_Chatbot_VehicleAudio", text);
    }

    [Fact]
    public void Script_14_unmasks_ambiguous_plates_and_adds_phone_batch()
    {
        var root = ScriptsRoot();
        var text14 = File.ReadAllText(Path.Combine(root, "14_alter_chatbot_open_unmask.sql"));
        Assert.Contains("SP_Chatbot_VehiclePhonesBatch", text14);
        Assert.Contains("fn_Chatbot_DriverResolveIdentity", text14);
        Assert.DoesNotContain("fn_Chatbot_MaskPlate(NormPlate)", text14);

        var identity = File.ReadAllText(Path.Combine(root, "00_helpers_normalize.sql"));
        Assert.DoesNotContain("fn_Chatbot_MaskPlate(NormPlate)", identity);
    }

    [Fact]
    public void ObdConfig_model_pk_is_ObdId_not_Id()
    {
        var props = typeof(ObdConfigModel).GetProperties().Select(p => p.Name).ToHashSet(StringComparer.OrdinalIgnoreCase);
        Assert.Contains("ObdId", props);
        Assert.DoesNotContain("Id", props);
    }

    [Fact]
    public void Chatbot_sql_ObdConfig_column_refs_match_known_schema()
    {
        var root = ScriptsRoot();
        var files = Directory.GetFiles(root, "*.sql")
            .Where(f => Regex.IsMatch(Path.GetFileName(f), @"^\d{2}_"))
            .Where(f => File.ReadAllText(f).Contains("dbo.ObdConfig", StringComparison.OrdinalIgnoreCase))
            .ToList();

        Assert.NotEmpty(files);

        // Alias.Column where table is ObdConfig (AS O / AS o / AS oc …)
        var aliasCol = new Regex(
            @"\b(?:O|o|oc|OC|Obd|obd)\.(?<col>[A-Za-z_][A-Za-z0-9_]*)\b",
            RegexOptions.Compiled);

        foreach (var file in files)
        {
            var text = File.ReadAllText(file);
            var name = Path.GetFileName(file);

            // Hard fail on the bug that broke deploy: ObdConfig has no Id
            Assert.False(
                Regex.IsMatch(text, @"\b(?:O|o|oc|OC)\.Id\b"),
                $"{name}: must not reference ObdConfig.Id — PK column is ObdId");

            foreach (Match m in aliasCol.Matches(text))
            {
                var col = m.Groups["col"].Value;
                Assert.True(
                    ObdConfigColumns.Contains(col),
                    $"{name}: unknown ObdConfig column '{col}'. Known: {string.Join(", ", ObdConfigColumns.OrderBy(x => x))}");
            }

            // Legacy weighing-exceptions join path (07) — link.ObdId = o.ObdId
            if (name.StartsWith("07_")
                && (text.Contains("INNER JOIN dbo.ObdConfig", StringComparison.OrdinalIgnoreCase)
                    || text.Contains("JOIN dbo.ObdConfig", StringComparison.OrdinalIgnoreCase)))
            {
                Assert.Matches(@"(?i)o\.ObdId\s*=\s*link\.ObdId|link\.ObdId\s*=\s*o\.ObdId", text);
            }
        }

        var obdDaily = File.ReadAllText(Path.Combine(root, "09_sp_chatbot_obd_daily.sql"));
        Assert.Contains("O.ObdId", obdDaily, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotMatch(@"\bO\.Id\b", obdDaily);
    }
}
