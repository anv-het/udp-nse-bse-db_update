// Package database handles SQL Server connection and operations
package database

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"strings"
	"time"

	"market-feed-server/config"
	"market-feed-server/models"

	_ "github.com/denisenkom/go-mssqldb"
)

// Database represents the database connection and operations
type Database struct {
	db     *sql.DB
	config *config.DatabaseConfig
}

// New creates a new database connection
func New(cfg *config.DatabaseConfig) (*Database, error) {
	connString := cfg.ConnectionString()

	db, err := sql.Open("sqlserver", connString)
	if err != nil {
		return nil, fmt.Errorf("failed to open database connection: %w", err)
	}

	// Configure connection pool
	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(time.Duration(cfg.ConnMaxLifetimeMinutes) * time.Minute)

	// Test connection
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	return &Database{
		db:     db,
		config: cfg,
	}, nil
}

// Close closes the database connection
func (d *Database) Close() error {
	if d.db != nil {
		return d.db.Close()
	}
	return nil
}

// EnsureTable ensures the table exists for the given segment
func (d *Database) EnsureTable(segmentType config.SegmentType) error {
	tableName := segmentType.GetTableName()
	if tableName == "" {
		return fmt.Errorf("invalid segment type: %s", segmentType)
	}

	// Check if table exists
	checkSQL := `
		SELECT COUNT(*) 
		FROM INFORMATION_SCHEMA.TABLES 
		WHERE TABLE_NAME = @tableName
	`

	var count int
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err := d.db.QueryRowContext(ctx, checkSQL, sql.Named("tableName", tableName)).Scan(&count)
	if err != nil {
		return fmt.Errorf("failed to check if table exists: %w", err)
	}

	if count == 0 {
		// Create table with Token, LTP, and UpdatedAt columns
		createSQL := fmt.Sprintf(`
			CREATE TABLE [dbo].[%s] (
				[Token] INT NOT NULL,
				[LTP] DECIMAL(18, 2) NOT NULL,
				[UpdatedAt] DATETIME2 NOT NULL DEFAULT GETDATE(),
				CONSTRAINT [PK_%s] PRIMARY KEY CLUSTERED ([Token] ASC)
			)
		`, tableName, tableName)

		_, err = d.db.ExecContext(ctx, createSQL)
		if err != nil {
			return fmt.Errorf("failed to create table %s: %w", tableName, err)
		}
		log.Printf("✅ Created table: %s (with UpdatedAt column)", tableName)
	} else {
		// Check if UpdatedAt column exists, add if missing
		checkColSQL := `
			SELECT COUNT(*) 
			FROM INFORMATION_SCHEMA.COLUMNS 
			WHERE TABLE_NAME = @tableName AND COLUMN_NAME = 'UpdatedAt'
		`
		var colCount int
		err = d.db.QueryRowContext(ctx, checkColSQL, sql.Named("tableName", tableName)).Scan(&colCount)
		if err == nil && colCount == 0 {
			// Add UpdatedAt column
			alterSQL := fmt.Sprintf(`ALTER TABLE [dbo].[%s] ADD [UpdatedAt] DATETIME2 NOT NULL DEFAULT GETDATE()`, tableName)
			_, err = d.db.ExecContext(ctx, alterSQL)
			if err != nil {
				log.Printf("⚠️ Failed to add UpdatedAt column to %s: %v", tableName, err)
			} else {
				log.Printf("✅ Added UpdatedAt column to table: %s", tableName)
			}
		}
		log.Printf("✅ Table exists: %s", tableName)
	}

	return nil
}

// SaveTokenLTPData truncates the table and inserts all Token -> LTP data
func (d *Database) SaveTokenLTPData(segmentType config.SegmentType, data []models.TokenLTP) error {
	if len(data) == 0 {
		return nil
	}

	tableName := segmentType.GetTableName()
	if tableName == "" {
		return fmt.Errorf("invalid segment type: %s", segmentType)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Start transaction
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	// Truncate table
	truncateSQL := fmt.Sprintf("TRUNCATE TABLE [dbo].[%s]", tableName)
	_, err = tx.ExecContext(ctx, truncateSQL)
	if err != nil {
		return fmt.Errorf("failed to truncate table %s: %w", tableName, err)
	}

	// Batch insert - SQL Server supports up to 1000 rows per INSERT statement
	// Since we use string formatting (no parameters), we can use larger batches
	batchSize := 1000
	for i := 0; i < len(data); i += batchSize {
		end := i + batchSize
		if end > len(data) {
			end = len(data)
		}
		batch := data[i:end]

		if err := d.insertBatch(ctx, tx, tableName, batch); err != nil {
			return fmt.Errorf("failed to insert batch: %w", err)
		}
	}

	// Commit transaction
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	return nil
}

// insertBatch inserts a batch of Token -> LTP data with UpdatedAt timestamp
// Uses string formatting to avoid SQL Server's 2100 parameter limit
func (d *Database) insertBatch(ctx context.Context, tx *sql.Tx, tableName string, data []models.TokenLTP) error {
	if len(data) == 0 {
		return nil
	}

	// Get current timestamp for UpdatedAt
	now := time.Now().Format("2006-01-02 15:04:05.000")

	// Build bulk insert statement with direct values (no parameters)
	// This avoids SQL Server's 2100 parameter limit
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("INSERT INTO [dbo].[%s] ([Token], [LTP], [UpdatedAt]) VALUES ", tableName))

	for i, item := range data {
		if i > 0 {
			sb.WriteString(", ")
		}
		// Format LTP with 2 decimal places
		sb.WriteString(fmt.Sprintf("(%d, %.2f, '%s')", item.Token, item.LTP, now))
	}

	_, err := tx.ExecContext(ctx, sb.String())
	return err
}

// GetTableRowCount returns the number of rows in a table
func (d *Database) GetTableRowCount(segmentType config.SegmentType) (int, error) {
	tableName := segmentType.GetTableName()
	if tableName == "" {
		return 0, fmt.Errorf("invalid segment type: %s", segmentType)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var count int
	query := fmt.Sprintf("SELECT COUNT(*) FROM [dbo].[%s]", tableName)
	err := d.db.QueryRowContext(ctx, query).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to get row count: %w", err)
	}

	return count, nil
}

// Ping tests the database connection
func (d *Database) Ping() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return d.db.PingContext(ctx)
}
