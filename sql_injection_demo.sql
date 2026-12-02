-- SQL Server / T-SQL learning example. Intentionally vulnerable.
-- Run only in a disposable local session; never use this pattern in production.
-- All records are fictional, and the temporary table is dropped at the end.

CREATE TABLE #InjectionDemoUsers (
    UserId INT PRIMARY KEY,
    Username NVARCHAR(50) NOT NULL
);

INSERT INTO #InjectionDemoUsers (UserId, Username)
VALUES (1, N'demo_alice'), (2, N'demo_bob');

-- Simulated untrusted input changes the WHERE clause to match every row.
DECLARE @Username NVARCHAR(100) = N''' OR 1=1 --';
DECLARE @UnsafeSql NVARCHAR(MAX);

SET @UnsafeSql =
    N'SELECT UserId, Username FROM #InjectionDemoUsers WHERE Username = '''
    + @Username + N''';';

SELECT @UnsafeSql AS GeneratedVulnerableQuery;
EXEC (@UnsafeSql);

-- Safe comparison: parameter binding treats the same input as a literal value.
-- The vulnerable query returns both rows; this query returns zero rows.
EXEC sys.sp_executesql
    N'SELECT UserId, Username FROM #InjectionDemoUsers WHERE Username = @Name;',
    N'@Name NVARCHAR(100)',
    @Name = @Username;

DROP TABLE #InjectionDemoUsers;
