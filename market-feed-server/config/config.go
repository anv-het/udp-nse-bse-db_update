// Package config handles configuration loading and management
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

// SegmentType represents different market segments
type SegmentType string

const (
	SegmentNSECM    SegmentType = "NSE_CM"
	SegmentNSEFO    SegmentType = "NSE_FO"
	SegmentNSEINDEX SegmentType = "NSE_INDEX"
	SegmentBSECM    SegmentType = "BSE_CM"
	SegmentBSEFO    SegmentType = "BSE_FO"
	SegmentBSEINDEX SegmentType = "BSE_INDEX"
)

// AllSegmentTypes returns all supported segment types
func AllSegmentTypes() []SegmentType {
	return []SegmentType{
		SegmentNSECM,
		SegmentNSEFO,
		SegmentNSEINDEX,
		SegmentBSECM,
		SegmentBSEFO,
		SegmentBSEINDEX,
	}
}

// GetTableName returns the database table name for a segment
func (s SegmentType) GetTableName() string {
	switch s {
	case SegmentNSECM:
		return "LIVE_UDP_NSE_CM"
	case SegmentNSEFO:
		return "LIVE_UDP_NSE_FO"
	case SegmentNSEINDEX:
		return "LIVE_UDP_NSE_INDEX"
	case SegmentBSECM:
		return "LIVE_UDP_BSE_CM"
	case SegmentBSEFO:
		return "LIVE_UDP_BSE_FO"
	case SegmentBSEINDEX:
		return "LIVE_UDP_BSE_INDEX"
	default:
		return ""
	}
}

// GetExchange returns the exchange name (NSE or BSE)
func (s SegmentType) GetExchange() string {
	if strings.HasPrefix(string(s), "NSE") {
		return "NSE"
	}
	return "BSE"
}

// GetSegmentName returns the segment name (CM, FO, INDEX)
func (s SegmentType) GetSegmentName() string {
	parts := strings.Split(string(s), "_")
	if len(parts) >= 2 {
		return parts[1]
	}
	return ""
}

// SegmentConfig holds configuration for a single market segment
type SegmentConfig struct {
	Type           SegmentType
	Enabled        bool
	MulticastIP    string
	Port           int
	SaveCSV        bool
	SaveDB         bool
	DBSyncDuration time.Duration // Segment-specific DB sync interval
}

// DatabaseConfig holds database connection settings
type DatabaseConfig struct {
	Host                   string
	Port                   int
	Username               string
	Password               string
	Database               string
	Driver                 string
	MaxOpenConns           int
	MaxIdleConns           int
	ConnMaxLifetimeMinutes int
}

// ConnectionString returns the SQL Server connection string
func (d *DatabaseConfig) ConnectionString() string {
	return fmt.Sprintf("sqlserver://%s:%s@%s:%d?database=%s&encrypt=disable",
		d.Username, d.Password, d.Host, d.Port, d.Database)
}

// MarketTimeConfig holds market timing configuration
type MarketTimeConfig struct {
	StartTime string
	EndTime   string
}

// IsMarketOpen checks if current time is within market hours
func (m *MarketTimeConfig) IsMarketOpen() bool {
	now := time.Now()
	location := now.Location()

	startTime, err := time.ParseInLocation("15:04:05", m.StartTime, location)
	if err != nil {
		return false
	}
	endTime, err := time.ParseInLocation("15:04:05", m.EndTime, location)
	if err != nil {
		return false
	}

	// Set the date to today
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, location)
	startTime = today.Add(time.Duration(startTime.Hour())*time.Hour +
		time.Duration(startTime.Minute())*time.Minute +
		time.Duration(startTime.Second())*time.Second)
	endTime = today.Add(time.Duration(endTime.Hour())*time.Hour +
		time.Duration(endTime.Minute())*time.Minute +
		time.Duration(endTime.Second())*time.Second)

	return now.After(startTime) && now.Before(endTime)
}

// TimeUntilMarketOpen returns duration until market opens
func (m *MarketTimeConfig) TimeUntilMarketOpen() time.Duration {
	now := time.Now()
	location := now.Location()

	startTime, err := time.ParseInLocation("15:04:05", m.StartTime, location)
	if err != nil {
		return 0
	}

	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, location)
	startTime = today.Add(time.Duration(startTime.Hour())*time.Hour +
		time.Duration(startTime.Minute())*time.Minute +
		time.Duration(startTime.Second())*time.Second)

	if now.Before(startTime) {
		return startTime.Sub(now)
	}
	return 0
}

// TimeUntilMarketClose returns duration until market closes
func (m *MarketTimeConfig) TimeUntilMarketClose() time.Duration {
	now := time.Now()
	location := now.Location()

	endTime, err := time.ParseInLocation("15:04:05", m.EndTime, location)
	if err != nil {
		return 0
	}

	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, location)
	endTime = today.Add(time.Duration(endTime.Hour())*time.Hour +
		time.Duration(endTime.Minute())*time.Minute +
		time.Duration(endTime.Second())*time.Second)

	if now.Before(endTime) {
		return endTime.Sub(now)
	}
	return 0
}

// Config holds all application configuration
type Config struct {
	Segments           map[SegmentType]*SegmentConfig
	Database           *DatabaseConfig
	MarketTime         *MarketTimeConfig
	DataSaveDuration   time.Duration
	CSVOutputDir       string
	NSEIndexMasterPath string // Path to NSE index master CSV for token mapping
	LogLevel           string
	LogToFile          bool
	LogFilePath        string
}

// Load loads configuration from .env file
func Load(envPath string) (*Config, error) {
	// Load .env file if it exists
	if envPath != "" {
		if err := godotenv.Load(envPath); err != nil {
			// Only return error if file was specified but couldn't be loaded
			if !os.IsNotExist(err) {
				return nil, fmt.Errorf("error loading .env file: %w", err)
			}
		}
	} else {
		// Try to load from default location
		_ = godotenv.Load(".env")
	}

	config := &Config{
		Segments: make(map[SegmentType]*SegmentConfig),
	}

	// Load market time configuration
	config.MarketTime = &MarketTimeConfig{
		StartTime: getEnv("MARKET_START_TIME", "09:15:00"),
		EndTime:   getEnv("MARKET_END_TIME", "15:30:00"),
	}

	// Load data save duration
	saveDurationSecs := getEnvInt("DATA_SAVE_DURATION_SECONDS", 10)
	config.DataSaveDuration = time.Duration(saveDurationSecs) * time.Second

	// Load CSV output directory
	config.CSVOutputDir = getEnv("CSV_OUTPUT_DIR", "csv_output")

	// Load NSE Index master file path
	config.NSEIndexMasterPath = getEnv("NSE_INDEX_MASTER_PATH", "nse_cm_index_master.csv")

	// Load logging configuration
	config.LogLevel = getEnv("LOG_LEVEL", "info")
	config.LogToFile = getEnvBool("LOG_TO_FILE", false)
	config.LogFilePath = getEnv("LOG_FILE_PATH", "logs/market-feed.log")

	// Load database configuration
	config.Database = &DatabaseConfig{
		Host:                   getEnv("DB_HOST", "192.168.102.120"),
		Port:                   getEnvInt("DB_PORT", 1433),
		Username:               getEnv("DB_USERNAME", "sa"),
		Password:               getEnv("DB_PASSWORD", "963852"),
		Database:               getEnv("DB_DATABASE", "AO"),
		Driver:                 getEnv("DB_DRIVER", "ODBC Driver 17 for SQL Server"),
		MaxOpenConns:           getEnvInt("DB_MAX_OPEN_CONNS", 10),
		MaxIdleConns:           getEnvInt("DB_MAX_IDLE_CONNS", 5),
		ConnMaxLifetimeMinutes: getEnvInt("DB_CONN_MAX_LIFETIME_MINUTES", 30),
	}

	// Load segment configurations
	for _, segType := range AllSegmentTypes() {
		segConfig := loadSegmentConfig(segType)
		config.Segments[segType] = segConfig
	}

	return config, nil
}

// loadSegmentConfig loads configuration for a specific segment
func loadSegmentConfig(segType SegmentType) *SegmentConfig {
	prefix := fmt.Sprintf("SEGMENT_%s_", segType)

	// Load DB sync duration with default values per segment
	defaultDuration := getDefaultDBSyncDuration(segType)
	dbSyncSecs := getEnvInt(prefix+"SAVE_DB_DURATION", defaultDuration)

	return &SegmentConfig{
		Type:           segType,
		Enabled:        getEnvBool(prefix+"ENABLED", false),
		MulticastIP:    getEnv(prefix+"MULTICAST_IP", ""),
		Port:           getEnvInt(prefix+"PORT", 0),
		SaveCSV:        getEnvBool(prefix+"SAVE_CSV", false),
		SaveDB:         getEnvBool(prefix+"SAVE_DB", false),
		DBSyncDuration: time.Duration(dbSyncSecs) * time.Second,
	}
}

// getDefaultDBSyncDuration returns default DB sync duration for each segment
func getDefaultDBSyncDuration(segType SegmentType) int {
	switch segType {
	case SegmentNSECM:
		return 8
	case SegmentNSEFO:
		return 15
	case SegmentNSEINDEX:
		return 7
	case SegmentBSECM:
		return 10
	case SegmentBSEFO:
		return 6
	case SegmentBSEINDEX:
		return 12
	default:
		return 10
	}
}

// GetEnabledSegments returns all enabled segment configurations
func (c *Config) GetEnabledSegments() []*SegmentConfig {
	var enabled []*SegmentConfig
	for _, seg := range c.Segments {
		if seg.Enabled {
			enabled = append(enabled, seg)
		}
	}
	return enabled
}

// HasAnyDBSaveEnabled returns true if any segment has DB saving enabled
func (c *Config) HasAnyDBSaveEnabled() bool {
	for _, seg := range c.Segments {
		if seg.Enabled && seg.SaveDB {
			return true
		}
	}
	return false
}

// HasAnyCSVSaveEnabled returns true if any segment has CSV saving enabled
func (c *Config) HasAnyCSVSaveEnabled() bool {
	for _, seg := range c.Segments {
		if seg.Enabled && seg.SaveCSV {
			return true
		}
	}
	return false
}

// Helper functions

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intVal, err := strconv.Atoi(value); err == nil {
			return intVal
		}
	}
	return defaultValue
}

func getEnvBool(key string, defaultValue bool) bool {
	if value := os.Getenv(key); value != "" {
		if boolVal, err := strconv.ParseBool(value); err == nil {
			return boolVal
		}
	}
	return defaultValue
}
