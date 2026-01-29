-- Market Feed Server - Database Schema
-- SQL Server 2016+ required
-- Database: AP (or as configured in .env)
--
-- UNIFIED SCHEMA: All tables have exactly 3 columns:
-- 1. Token (INT) - Primary Key
-- 2. LTP (DECIMAL) - Last Traded Price
-- 3. UpdatedAt (DATETIME2) - Timestamp when DB save happens
--
-- IMPORTANT: Every DB save cycle:
-- 1. TRUNCATE the table
-- 2. INSERT fresh snapshot data

-- ============================================
-- Table: LIVE_UDP_NSE_CM
-- NSE Cash Market Token -> LTP mapping
-- ============================================
IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='LIVE_UDP_NSE_CM' AND xtype='U')
BEGIN
    CREATE TABLE LIVE_UDP_NSE_CM (
        Token INT PRIMARY KEY NOT NULL,
        LTP DECIMAL(18, 2) NOT NULL,
        UpdatedAt DATETIME2 NOT NULL DEFAULT GETDATE()
    );
    
    PRINT 'Created table: LIVE_UDP_NSE_CM';
END
GO

-- ============================================
-- Table: LIVE_UDP_NSE_FO
-- NSE Futures & Options Token -> LTP mapping
-- ============================================
IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='LIVE_UDP_NSE_FO' AND xtype='U')
BEGIN
    CREATE TABLE LIVE_UDP_NSE_FO (
        Token INT PRIMARY KEY NOT NULL,
        LTP DECIMAL(18, 2) NOT NULL,
        UpdatedAt DATETIME2 NOT NULL DEFAULT GETDATE()
    );
    
    PRINT 'Created table: LIVE_UDP_NSE_FO';
END
GO

-- ============================================
-- Table: LIVE_UDP_NSE_INDEX
-- NSE Index Token -> LTP mapping
-- ============================================
IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='LIVE_UDP_NSE_INDEX' AND xtype='U')
BEGIN
    CREATE TABLE LIVE_UDP_NSE_INDEX (
        Token INT PRIMARY KEY NOT NULL,
        LTP DECIMAL(18, 2) NOT NULL,
        UpdatedAt DATETIME2 NOT NULL DEFAULT GETDATE()
    );
    
    PRINT 'Created table: LIVE_UDP_NSE_INDEX';
END
GO

-- ============================================
-- Table: LIVE_UDP_BSE_CM
-- BSE Cash Market Token -> LTP mapping
-- ============================================
IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='LIVE_UDP_BSE_CM' AND xtype='U')
BEGIN
    CREATE TABLE LIVE_UDP_BSE_CM (
        Token INT PRIMARY KEY NOT NULL,
        LTP DECIMAL(18, 2) NOT NULL,
        UpdatedAt DATETIME2 NOT NULL DEFAULT GETDATE()
    );
    
    PRINT 'Created table: LIVE_UDP_BSE_CM';
END
GO

-- ============================================
-- Table: LIVE_UDP_BSE_FO
-- BSE Futures & Options Token -> LTP mapping
-- ============================================
IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='LIVE_UDP_BSE_FO' AND xtype='U')
BEGIN
    CREATE TABLE LIVE_UDP_BSE_FO (
        Token INT PRIMARY KEY NOT NULL,
        LTP DECIMAL(18, 2) NOT NULL,
        UpdatedAt DATETIME2 NOT NULL DEFAULT GETDATE()
    );
    
    PRINT 'Created table: LIVE_UDP_BSE_FO';
END
GO

-- ============================================
-- Table: LIVE_UDP_BSE_INDEX
-- BSE Index Token -> LTP mapping
-- ============================================
IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='LIVE_UDP_BSE_INDEX' AND xtype='U')
BEGIN
    CREATE TABLE LIVE_UDP_BSE_INDEX (
        Token INT PRIMARY KEY NOT NULL,
        LTP DECIMAL(18, 2) NOT NULL,
        UpdatedAt DATETIME2 NOT NULL DEFAULT GETDATE()
    );
    
    PRINT 'Created table: LIVE_UDP_BSE_INDEX';
END
GO

-- ============================================
-- Grant permissions (adjust as needed)
-- ============================================
-- GRANT SELECT, INSERT, DELETE ON LIVE_UDP_NSE_CM TO [YourAppUser];
-- GRANT SELECT, INSERT, DELETE ON LIVE_UDP_NSE_FO TO [YourAppUser];
-- GRANT SELECT, INSERT, DELETE ON LIVE_UDP_NSE_INDEX TO [YourAppUser];
-- GRANT SELECT, INSERT, DELETE ON LIVE_UDP_BSE_CM TO [YourAppUser];
-- GRANT SELECT, INSERT, DELETE ON LIVE_UDP_BSE_FO TO [YourAppUser];
-- GRANT SELECT, INSERT, DELETE ON LIVE_UDP_BSE_INDEX TO [YourAppUser];
-- GO
