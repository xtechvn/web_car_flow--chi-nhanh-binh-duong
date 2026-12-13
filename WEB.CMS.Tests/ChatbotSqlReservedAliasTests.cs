using System.Text;
using System.Text.RegularExpressions;
using Microsoft.SqlServer.TransactSql.ScriptDom;

namespace WEB.CMS.Tests;

/// <summary>
/// Static guard: unbracketed reserved-word column aliases (e.g. AS LineNo) break SQL Server.
/// Uses ScriptDom so CAST(... AS INT) type names are not mistaken for aliases.
/// </summary>
public class ChatbotSqlReservedAliasTests
{
    /// <summary>
    /// T-SQL reserved keywords that fail as unquoted column aliases (LINENO etc.).
    /// Source: SQL Server reserved keywords + ODBC reserved that commonly break AS-aliases.
    /// </summary>
    private static readonly HashSet<string> ReservedAliases = new(StringComparer.OrdinalIgnoreCase)
    {
        "ADD", "ALL", "ALTER", "AND", "ANY", "AS", "ASC", "AUTHORIZATION", "BACKUP", "BEGIN",
        "BETWEEN", "BREAK", "BROWSE", "BULK", "BY", "CASCADE", "CASE", "CHECK", "CHECKPOINT",
        "CLOSE", "CLUSTERED", "COALESCE", "COLLATE", "COLUMN", "COMMIT", "COMPUTE", "CONSTRAINT",
        "CONTAINS", "CONTAINSTABLE", "CONTINUE", "CONVERT", "COUNT", "CREATE", "CROSS", "CURRENT",
        "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "CURRENT_USER", "CURSOR", "DATABASE",
        "DBCC", "DEALLOCATE", "DECLARE", "DEFAULT", "DELETE", "DENY", "DESC", "DISK", "DISTINCT",
        "DISTRIBUTED", "DOUBLE", "DROP", "DUMP", "ELSE", "END", "ERRLVL", "ESCAPE", "EXCEPT",
        "EXEC", "EXECUTE", "EXISTS", "EXIT", "EXTERNAL", "FETCH", "FILE", "FILLFACTOR", "FOR",
        "FOREIGN", "FREETEXT", "FREETEXTTABLE", "FROM", "FULL", "FUNCTION", "GOTO", "GRANT",
        "GROUP", "HAVING", "HOLDLOCK", "IDENTITY", "IDENTITY_INSERT", "IDENTITYCOL", "IF", "IN",
        "INDEX", "INNER", "INSERT", "INTERSECT", "INTO", "IS", "JOIN", "KEY", "KILL", "LEFT",
        "LIKE", "LINENO", "LOAD", "MERGE", "NATIONAL", "NOCHECK", "NONCLUSTERED", "NOT", "NULL",
        "NULLIF", "OF", "OFF", "OFFSETS", "ON", "OPEN", "OPENDATASOURCE", "OPENQUERY", "OPENROWSET",
        "OPENXML", "OPTION", "OR", "ORDER", "OUTER", "OVER", "PERCENT", "PIVOT", "PLAN", "PRECISION",
        "PRIMARY", "PRINT", "PROC", "PROCEDURE", "PUBLIC", "RAISERROR", "READ", "READTEXT",
        "RECONFIGURE", "REFERENCES", "REPLICATION", "RESTORE", "RESTRICT", "RETURN", "REVERT",
        "REVOKE", "RIGHT", "ROLLBACK", "ROWCOUNT", "ROWGUIDCOL", "RULE", "SAVE", "SCHEMA",
        "SECURITYAUDIT", "SELECT", "SEMANTICKEYPHRASETABLE", "SEMANTICSIMILARITYDETAILSTABLE",
        "SEMANTICSIMILARITYTABLE", "SESSION_USER", "SET", "SETUSER", "SHUTDOWN", "SOME",
        "STATISTICS", "SYSTEM_USER", "TABLE", "TABLESAMPLE", "TEXTSIZE", "THEN", "TO", "TOP",
        "TRAN", "TRANSACTION", "TRIGGER", "TRUNCATE", "TRY_CONVERT", "TSEQUAL", "UNION", "UNIQUE",
        "UNPIVOT", "UPDATE", "UPDATETEXT", "USE", "USER", "VALUES", "VARYING", "VIEW", "WAITFOR",
        "WHEN", "WHERE", "WHILE", "WITH", "WRITETEXT"
    };

    private static string ScriptsRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir != null)
        {
            var candidate = Path.Combine(dir.FullName, "Database", "Chatbot");
            if (Directory.Exists(candidate)) return candidate;
            dir = dir.Parent;
        }
        throw new DirectoryNotFoundException("Database/Chatbot not found");
    }

    [Fact]
    public void Chatbot_sql_column_aliases_do_not_use_unquoted_reserved_words()
    {
        var root = ScriptsRoot();
        var files = Directory.GetFiles(root, "*.sql", SearchOption.AllDirectories)
            .OrderBy(f => f, StringComparer.OrdinalIgnoreCase)
            .ToList();
        Assert.NotEmpty(files);

        var violations = new List<string>();
        foreach (var file in files)
        {
            var relative = Path.GetRelativePath(root, file);
            var text = File.ReadAllText(file);
            foreach (var hit in FindUnquotedReservedAliases(text))
                violations.Add($"{relative}:{hit.Line}: AS {hit.Alias} — use AS [{hit.Alias}]");
        }

        Assert.True(
            violations.Count == 0,
            "Unquoted reserved-word column aliases break SQL Server (e.g. AS LineNo).\n"
            + string.Join("\n", violations));
    }

    [Fact]
    public void Detects_LineNo_alias_without_brackets()
    {
        const string bad = "SELECT M.SkuLine AS LineNo FROM dbo.VehicleMultiWeight AS M;";
        var hits = FindUnquotedReservedAliases(bad).ToList();
        Assert.Contains(hits, h => h.Alias.Equals("LineNo", StringComparison.OrdinalIgnoreCase));

        const string good = "SELECT M.SkuLine AS [LineNo] FROM dbo.VehicleMultiWeight AS M;";
        Assert.Empty(FindUnquotedReservedAliases(good));
    }

    [Fact]
    public void Does_not_flag_CAST_type_names_as_aliases()
    {
        const string sql = "SELECT CAST(1 AS INT) AS VehicleId, TRY_CAST(N'x' AS NVARCHAR(50)) AS Name;";
        Assert.Empty(FindUnquotedReservedAliases(sql));
    }

    private static IEnumerable<(string Alias, int Line)> FindUnquotedReservedAliases(string sql)
    {
        var parser = new TSql160Parser(initialQuotedIdentifiers: false);
        var batches = SplitGoBatches(sql);
        foreach (var batch in batches)
        {
            if (string.IsNullOrWhiteSpace(batch.Text)) continue;

            using var reader = new StringReader(batch.Text);
            var fragment = parser.Parse(reader, out IList<ParseError> errors);
            // Incomplete / comment-only / sqlcmd fragments may not parse; fall back to regex for those.
            if (errors is { Count: > 0 } || fragment == null)
            {
                foreach (var hit in RegexFallback(batch.Text, batch.BaseLine))
                    yield return hit;
                continue;
            }

            var visitor = new ReservedAliasVisitor(ReservedAliases, batch.BaseLine);
            fragment.Accept(visitor);
            foreach (var hit in visitor.Hits)
                yield return hit;
        }
    }

    /// <summary>GO batch splitter preserving approximate 1-based line offsets.</summary>
    private static List<(string Text, int BaseLine)> SplitGoBatches(string sql)
    {
        var lines = sql.Replace("\r\n", "\n").Replace('\r', '\n').Split('\n');
        var result = new List<(string, int)>();
        var sb = new StringBuilder();
        var batchStart = 1;
        for (var i = 0; i < lines.Length; i++)
        {
            var line = lines[i];
            if (Regex.IsMatch(line, @"^\s*GO\s*(?:--.*)?$", RegexOptions.IgnoreCase))
            {
                result.Add((sb.ToString(), batchStart));
                sb.Clear();
                batchStart = i + 2;
                continue;
            }
            sb.AppendLine(line);
        }
        result.Add((sb.ToString(), batchStart));
        return result;
    }

    /// <summary>
    /// Fallback when ScriptDom cannot parse a batch: match AS Identifier not preceded by CAST/TRY_CAST type context.
    /// </summary>
    private static IEnumerable<(string Alias, int Line)> RegexFallback(string batch, int baseLine)
    {
        var lines = batch.Replace("\r\n", "\n").Replace('\r', '\n').Split('\n');
        // Column alias: AS Ident (not AS [Ident], not CAST/TRY_CAST type AS)
        var aliasRx = new Regex(
            @"(?<!TRY_\s*CAST\s*\([^)]*)(?<!CAST\s*\([^)]*)\bAS\s+(?!\[)(?<alias>[A-Za-z_][A-Za-z0-9_]*)\b(?!\s*\()",
            RegexOptions.IgnoreCase | RegexOptions.Compiled);

        // Types that appear after CAST(... AS type) — skip these even if lookbehind missed nested parens
        var typeNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "INT", "BIGINT", "SMALLINT", "TINYINT", "BIT", "DECIMAL", "NUMERIC", "FLOAT", "REAL",
            "MONEY", "SMALLMONEY", "DATE", "DATETIME", "DATETIME2", "DATETIMEOFFSET", "SMALLDATETIME",
            "TIME", "CHAR", "VARCHAR", "NCHAR", "NVARCHAR", "TEXT", "NTEXT", "BINARY", "VARBINARY",
            "IMAGE", "UNIQUEIDENTIFIER", "XML", "SQL_VARIANT", "HIERARCHYID", "SYSNAME"
        };

        for (var i = 0; i < lines.Length; i++)
        {
            var line = lines[i];
            // Strip line comments
            var comment = line.IndexOf("--", StringComparison.Ordinal);
            if (comment >= 0) line = line[..comment];

            foreach (Match m in aliasRx.Matches(line))
            {
                var alias = m.Groups["alias"].Value;
                if (typeNames.Contains(alias)) continue;
                if (!ReservedAliases.Contains(alias)) continue;
                // Skip table aliases that are single letters / short CTE names? Keep strict: only reserved.
                yield return (alias, baseLine + i);
            }
        }
    }

    private sealed class ReservedAliasVisitor : TSqlFragmentVisitor
    {
        private readonly HashSet<string> _reserved;
        private readonly int _baseLine;
        public List<(string Alias, int Line)> Hits { get; } = new();

        public ReservedAliasVisitor(HashSet<string> reserved, int baseLine)
        {
            _reserved = reserved;
            _baseLine = baseLine;
        }

        public override void Visit(SelectScalarExpression node)
        {
            var col = node.ColumnName;
            var id = col?.Identifier;
            if (id != null
                && id.QuoteType == QuoteType.NotQuoted
                && !string.IsNullOrEmpty(id.Value)
                && _reserved.Contains(id.Value))
            {
                var line = _baseLine + Math.Max(0, id.StartLine - 1);
                Hits.Add((id.Value, line));
            }

            base.Visit(node);
        }
    }
}
