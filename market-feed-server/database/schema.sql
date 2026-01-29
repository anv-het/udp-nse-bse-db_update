-- Market Feed Server - Database Schema
-- SQL Server 2016+ required
-- Database: AO (or as configured in .env)

-- ============================================
-- Table: NSE_CM_LTP
-- NSE Cash Market Token -> LTP mapping
-- ============================================
IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='NSE_CM_LTP' AND xtype='U')
BEGIN
    CREATE TABLE NSE_CM_LTP (
        Token INT PRIMARY KEY NOT NULL,
        LTP DECIMAL(18, 2) NOT NULL,
        UpdatedAt DATETIME2 NOT NULL DEFAULT GETDATE()
    );
    
    CREATE NONCLUSTERED INDEX IX_NSE_CM_LTP_UpdatedAt 
    ON NSE_CM_LTP(UpdatedAt DESC);
    
    PRINT 'Created table: NSE_CM_LTP';
END
GO

-- ============================================
-- Table: NSE_FO_LTP
-- NSE Futures & Options Token -> LTP mapping
-- ============================================
IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='NSE_FO_LTP' AND xtype='U')
BEGIN
    CREATE TABLE NSE_FO_LTP (
        Token INT PRIMARY KEY NOT NULL,
        LTP DECIMAL(18, 2) NOT NULL,
        UpdatedAt DATETIME2 NOT NULL DEFAULT GETDATE()
    );
    
    CREATE NONCLUSTERED INDEX IX_NSE_FO_LTP_UpdatedAt 
    ON NSE_FO_LTP(UpdatedAt DESC);
    
    PRINT 'Created table: NSE_FO_LTP';
END
GO

-- ============================================
-- Table: NSE_INDEX_LTP
-- NSE Index Token -> LTP mapping
-- ============================================
IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='NSE_INDEX_LTP' AND xtype='U')
BEGIN
    CREATE TABLE NSE_INDEX_LTP (
        Token INT PRIMARY KEY NOT NULL,
        LTP DECIMAL(18, 2) NOT NULL,
        UpdatedAt DATETIME2 NOT NULL DEFAULT GETDATE()
    );
    
    CREATE NONCLUSTERED INDEX IX_NSE_INDEX_LTP_UpdatedAt 
    ON NSE_INDEX_LTP(UpdatedAt DESC);
    
    PRINT 'Created table: NSE_INDEX_LTP';
END
GO

-- ============================================
-- Table: BSE_CM_LTP
-- BSE Cash Market Token -> LTP mapping
-- ============================================
IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='BSE_CM_LTP' AND xtype='U')
BEGIN
    CREATE TABLE BSE_CM_LTP (
        Token INT PRIMARY KEY NOT NULL,
        LTP DECIMAL(18, 2) NOT NULL,
        UpdatedAt DATETIME2 NOT NULL DEFAULT GETDATE()
    );
    
    CREATE NONCLUSTERED INDEX IX_BSE_CM_LTP_UpdatedAt 
    ON BSE_CM_LTP(UpdatedAt DESC);
    
    PRINT 'Created table: BSE_CM_LTP';
END
GO

-- ============================================
-- Table: BSE_FO_LTP
-- BSE Futures & Options Token -> LTP mapping
-- ============================================
IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='BSE_FO_LTP' AND xtype='U')
BEGIN
    CREATE TABLE BSE_FO_LTP (
        Token INT PRIMARY KEY NOT NULL,
        LTP DECIMAL(18, 2) NOT NULL,
        UpdatedAt DATETIME2 NOT NULL DEFAULT GETDATE()
    );
    
    CREATE NONCLUSTERED INDEX IX_BSE_FO_LTP_UpdatedAt 
    ON BSE_FO_LTP(UpdatedAt DESC);
    
    PRINT 'Created table: BSE_FO_LTP';
END
GO

-- ============================================
-- Table: BSE_INDEX_LTP
-- BSE Index Token -> LTP mapping
-- ============================================
IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='BSE_INDEX_LTP' AND xtype='U')
BEGIN
    CREATE TABLE BSE_INDEX_LTP (
        Token INT PRIMARY KEY NOT NULL,
        LTP DECIMAL(18, 2) NOT NULL,
        UpdatedAt DATETIME2 NOT NULL DEFAULT GETDATE()
    );
    
    CREATE NONCLUSTERED INDEX IX_BSE_INDEX_LTP_UpdatedAt 
    ON BSE_INDEX_LTP(UpdatedAt DESC);
    
    PRINT 'Created table: BSE_INDEX_LTP';
END
GO

-- ============================================
-- Migration: Add UpdatedAt column to existing tables
-- Run this if tables already exist without UpdatedAt
-- ============================================
DECLARE @TableName NVARCHAR(128);
DECLARE @SQL NVARCHAR(MAX);

DECLARE tables_cursor CURSOR FOR
SELECT name FROM sys.tables 
WHERE name IN ('NSE_CM_LTP', 'NSE_FO_LTP', 'NSE_INDEX_LTP', 'BSE_CM_LTP', 'BSE_FO_LTP', 'BSE_INDEX_LTP');

OPEN tables_cursor;
FETCH NEXT FROM tables_cursor INTO @TableName;

WHILE @@FETCH_STATUS = 0
BEGIN
    -- Check if UpdatedAt column exists
    IF NOT EXISTS (
        SELECT 1 FROM sys.columns 
        WHERE object_id = OBJECT_ID(@TableName) AND name = 'UpdatedAt'
    )
    BEGIN
        SET @SQL = 'ALTER TABLE ' + @TableName + ' ADD UpdatedAt DATETIME2 NOT NULL DEFAULT GETDATE()';
        EXEC sp_executesql @SQL;
        PRINT 'Added UpdatedAt column to: ' + @TableName;
        
        -- Create index on UpdatedAt
        SET @SQL = 'CREATE NONCLUSTERED INDEX IX_' + @TableName + '_UpdatedAt ON ' + @TableName + '(UpdatedAt DESC)';
        EXEC sp_executesql @SQL;
        PRINT 'Created index on UpdatedAt for: ' + @TableName;
    END
    
    FETCH NEXT FROM tables_cursor INTO @TableName;
END

CLOSE tables_cursor;
DEALLOCATE tables_cursor;
GO

-- ============================================
-- Stored Procedure: usp_UpsertTokenLTP
-- Upserts a single Token -> LTP record
-- ============================================
IF EXISTS (SELECT * FROM sys.procedures WHERE name = 'usp_UpsertTokenLTP')
    DROP PROCEDURE usp_UpsertTokenLTP;
GO

CREATE PROCEDURE usp_UpsertTokenLTP
    @TableName NVARCHAR(128),
    @Token INT,
    @LTP DECIMAL(18, 2)
AS
BEGIN
    SET NOCOUNT ON;
    
    DECLARE @SQL NVARCHAR(MAX);
    
    SET @SQL = N'
    MERGE ' + QUOTENAME(@TableName) + ' AS target
    USING (SELECT @Token AS Token, @LTP AS LTP) AS source
    ON target.Token = source.Token
    WHEN MATCHED THEN
        UPDATE SET LTP = source.LTP, UpdatedAt = GETDATE()
    WHEN NOT MATCHED THEN
        INSERT (Token, LTP, UpdatedAt) VALUES (source.Token, source.LTP, GETDATE());
    ';
    
    EXEC sp_executesql @SQL, N'@Token INT, @LTP DECIMAL(18,2)', @Token, @LTP;
END
GO

-- ============================================
-- Stored Procedure: usp_GetAllTokenLTPs
-- Gets all Token -> LTP records from a table
-- ============================================
IF EXISTS (SELECT * FROM sys.procedures WHERE name = 'usp_GetAllTokenLTPs')
    DROP PROCEDURE usp_GetAllTokenLTPs;
GO

CREATE PROCEDURE usp_GetAllTokenLTPs
    @TableName NVARCHAR(128)
AS
BEGIN
    SET NOCOUNT ON;
    
    DECLARE @SQL NVARCHAR(MAX);
    
    SET @SQL = N'SELECT Token, LTP, UpdatedAt FROM ' + QUOTENAME(@TableName) + ' ORDER BY Token';
    
    EXEC sp_executesql @SQL;
END
GO

-- ============================================
-- Stored Procedure: usp_GetTokenLTP
-- Gets LTP for a specific Token
-- ============================================
IF EXISTS (SELECT * FROM sys.procedures WHERE name = 'usp_GetTokenLTP')
    DROP PROCEDURE usp_GetTokenLTP;
GO

CREATE PROCEDURE usp_GetTokenLTP
    @TableName NVARCHAR(128),
    @Token INT
AS
BEGIN
    SET NOCOUNT ON;
    
    DECLARE @SQL NVARCHAR(MAX);
    
    SET @SQL = N'SELECT Token, LTP, UpdatedAt FROM ' + QUOTENAME(@TableName) + ' WHERE Token = @Token';
    
    EXEC sp_executesql @SQL, N'@Token INT', @Token;
END
GO

-- ============================================
-- Stored Procedure: usp_GetRecentlyUpdated
-- Gets tokens updated in the last N seconds
-- ============================================
IF EXISTS (SELECT * FROM sys.procedures WHERE name = 'usp_GetRecentlyUpdated')
    DROP PROCEDURE usp_GetRecentlyUpdated;
GO

CREATE PROCEDURE usp_GetRecentlyUpdated
    @TableName NVARCHAR(128),
    @Seconds INT = 60
AS
BEGIN
    SET NOCOUNT ON;
    
    DECLARE @SQL NVARCHAR(MAX);
    
    SET @SQL = N'
    SELECT Token, LTP, UpdatedAt 
    FROM ' + QUOTENAME(@TableName) + ' 
    WHERE UpdatedAt >= DATEADD(SECOND, -@Seconds, GETDATE())
    ORDER BY UpdatedAt DESC';
    
    EXEC sp_executesql @SQL, N'@Seconds INT', @Seconds;
END
GO

-- ============================================
-- View: vw_AllLTPs
-- Combined view of all segment LTPs
-- ============================================
IF EXISTS (SELECT * FROM sys.views WHERE name = 'vw_AllLTPs')
    DROP VIEW vw_AllLTPs;
GO

CREATE VIEW vw_AllLTPs AS
SELECT 'NSE_CM' AS Segment, Token, LTP, UpdatedAt FROM NSE_CM_LTP
UNION ALL
SELECT 'NSE_FO' AS Segment, Token, LTP, UpdatedAt FROM NSE_FO_LTP
UNION ALL
SELECT 'NSE_INDEX' AS Segment, Token, LTP, UpdatedAt FROM NSE_INDEX_LTP
UNION ALL
SELECT 'BSE_CM' AS Segment, Token, LTP, UpdatedAt FROM BSE_CM_LTP
UNION ALL
SELECT 'BSE_FO' AS Segment, Token, LTP, UpdatedAt FROM BSE_FO_LTP
UNION ALL
SELECT 'BSE_INDEX' AS Segment, Token, LTP, UpdatedAt FROM BSE_INDEX_LTP;
GO

-- ============================================
-- Sample Queries
-- ============================================

-- Get all NSE Cash Market LTPs
-- SELECT * FROM NSE_CM_LTP ORDER BY Token;

-- Get a specific token's LTP
-- EXEC usp_GetTokenLTP 'NSE_CM_LTP', 1234;

-- Get tokens updated in last 5 minutes
-- EXEC usp_GetRecentlyUpdated 'NSE_CM_LTP', 300;

-- Get all LTPs across all segments
-- SELECT * FROM vw_AllLTPs ORDER BY Segment, Token;

-- Count tokens per segment
-- SELECT Segment, COUNT(*) AS TokenCount FROM vw_AllLTPs GROUP BY Segment;

PRINT 'Database schema setup complete!';
GO
