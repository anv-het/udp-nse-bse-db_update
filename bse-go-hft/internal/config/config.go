// Package config provides configuration for BSE HFT system
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// Constants for BSE multicast feeds
const (
	DefaultMulticastIP = "239.1.2.5"
	DefaultEQPort      = 26001 // Equity Cash
	DefaultFOPort      = 26002 // F&O Derivatives
	DefaultBufferSize  = 65536

	// Internal API for downloading token files
	InternalAPIURL = "http://192.168.102.166:2060/v1/sftp-files"

	// BSE packet structure
	HeaderSize = 36
	RecordSize = 264 // BSE uses 264-byte records
	MaxRecords = 8

	// Message types
	MsgTypeEquity     = 2020
	MsgTypeDerivative = 2021

	// HFT settings
	RingBufferSize    = 1 << 16 // 65536 slots
	MaxLatencySamples = 100000
	SocketRcvBuf      = 16 * 1024 * 1024 // 16MB socket buffer
)

// Config holds all application configuration
type Config struct {
	// Segments to enable
	Segments SegmentsConfig `json:"segments"`

	// Segments for CSV saving (used by central server)
	SegmentsSaveCSV SegmentsSaveCSVConfig `json:"segments_save_csv"`

	// Scheduling configuration for central server
	Scheduling SchedulingConfig `json:"scheduling"`

	// Message types to enable
	MessageTypes MessageTypesConfig `json:"message_types"`

	// Multicast settings
	MulticastCM MulticastConfig `json:"multicast_cm"`
	MulticastFO MulticastConfig `json:"multicast_fo"`

	// API settings
	API APIConfig `json:"api"`

	// Data management
	DataManagement DataManagementConfig `json:"data_management"`

	// Output settings
	Output OutputConfig `json:"output"`
}

// SegmentsConfig configures which feeds to enable
type SegmentsConfig struct {
	CMEnabled bool `json:"cm_enabled"` // Equity Cash (port 26001)
	FOEnabled bool `json:"fo_enabled"` // Derivatives (port 26002)
}

// SegmentsSaveCSVConfig configures which segments save CSV data (for central server)
type SegmentsSaveCSVConfig struct {
	CMEnabled    bool `json:"cm_enabled"`    // Equity Cash CSV saving
	FOEnabled    bool `json:"fo_enabled"`    // F&O Derivatives CSV saving
	IndexEnabled bool `json:"index_enabled"` // Index data (2011/2012) CSV saving
}

// SchedulingConfig configures cron-like scheduling for central server
type SchedulingConfig struct {
	DailyCronStartTime string `json:"daily_cron_start_time"` // Start time in HH:MM format (e.g., "09:00")
	DailyCronEndTime   string `json:"daily_cron_end_time"`   // End time in HH:MM format (e.g., "15:45")
	RunMode            string `json:"run_mode"`              // "continuous" or "manual"
}

// MessageTypesConfig configures which message types to capture
type MessageTypesConfig struct {
	Type2011Enabled bool `json:"2011_enabled"` // Critical Indices (1 sec frequency)
	Type2012Enabled bool `json:"2012_enabled"` // Regular Indices (8 sec frequency)
	Type2017Enabled bool `json:"2017_enabled"` // Auction Market Picture / Trade Data
	Type2020Enabled bool `json:"2020_enabled"` // Equity Quotes
	Type2021Enabled bool `json:"2021_enabled"` // Derivatives Quotes
}

// MulticastConfig holds multicast settings
type MulticastConfig struct {
	IP           string        `json:"ip"`
	Port         int           `json:"port"`
	BufferSize   int           `json:"buffer_size"`
	SocketRcvBuf int           `json:"socket_rcvbuf"`
	ReadTimeout  time.Duration `json:"read_timeout"`
}

// APIConfig holds API settings
type APIConfig struct {
	BaseURL string `json:"base_url"`
	Timeout int    `json:"timeout"`
}

// DataManagementConfig holds data file settings
type DataManagementConfig struct {
	TokensDir   string `json:"tokens_dir"`
	OutputDir   string `json:"output_dir"`
	KeepDays    int    `json:"keep_days"`
	AutoCleanup bool   `json:"auto_cleanup"`
}

// OutputConfig holds output settings
type OutputConfig struct {
	EnableCSV  bool `json:"enable_csv"`
	EnableJSON bool `json:"enable_json"`
}

// DefaultConfig returns configuration with sensible defaults
func DefaultConfig() *Config {
	return &Config{
		Segments: SegmentsConfig{
			CMEnabled: true,
			FOEnabled: true,
		},
		SegmentsSaveCSV: SegmentsSaveCSVConfig{
			CMEnabled:    true,
			FOEnabled:    true,
			IndexEnabled: true,
		},
		Scheduling: SchedulingConfig{
			DailyCronStartTime: "09:00",
			DailyCronEndTime:   "15:45",
			RunMode:            "manual", // Default to manual mode
		},
		MessageTypes: MessageTypesConfig{
			Type2011Enabled: true, // Critical indices
			Type2012Enabled: true, // Regular indices
			Type2017Enabled: true, // Auction/Trade data
			Type2020Enabled: true, // Equity quotes
			Type2021Enabled: true, // Derivatives quotes
		},
		MulticastCM: MulticastConfig{
			IP:           DefaultMulticastIP,
			Port:         DefaultEQPort,
			BufferSize:   DefaultBufferSize,
			SocketRcvBuf: SocketRcvBuf,
			ReadTimeout:  100 * time.Millisecond,
		},
		MulticastFO: MulticastConfig{
			IP:           DefaultMulticastIP,
			Port:         DefaultFOPort,
			BufferSize:   DefaultBufferSize,
			SocketRcvBuf: SocketRcvBuf,
			ReadTimeout:  100 * time.Millisecond,
		},
		API: APIConfig{
			BaseURL: InternalAPIURL,
			Timeout: 30,
		},
		DataManagement: DataManagementConfig{
			TokensDir:   "./data/tokens",
			OutputDir:   "./data/processed_csv",
			KeepDays:    7,
			AutoCleanup: true,
		},
		Output: OutputConfig{
			EnableCSV:  true,
			EnableJSON: false,
		},
	}
}

// LoadConfig loads configuration from a JSON file
func LoadConfig(path string) (*Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	config := DefaultConfig()
	if err := json.NewDecoder(file).Decode(config); err != nil {
		return nil, err
	}

	// Apply defaults for any zero values
	config.applyDefaults()

	return config, nil
}

// LoadOrDefault loads config from file, or returns defaults if file doesn't exist
func LoadOrDefault(path string) *Config {
	config, err := LoadConfig(path)
	if err != nil {
		return DefaultConfig()
	}
	return config
}

// applyDefaults ensures all required fields have values
func (c *Config) applyDefaults() {
	defaults := DefaultConfig()

	if c.MulticastCM.IP == "" {
		c.MulticastCM.IP = defaults.MulticastCM.IP
	}
	if c.MulticastCM.Port == 0 {
		c.MulticastCM.Port = defaults.MulticastCM.Port
	}
	if c.MulticastCM.BufferSize == 0 {
		c.MulticastCM.BufferSize = defaults.MulticastCM.BufferSize
	}
	if c.MulticastCM.SocketRcvBuf == 0 {
		c.MulticastCM.SocketRcvBuf = defaults.MulticastCM.SocketRcvBuf
	}
	if c.MulticastCM.ReadTimeout == 0 {
		c.MulticastCM.ReadTimeout = defaults.MulticastCM.ReadTimeout
	}

	if c.MulticastFO.IP == "" {
		c.MulticastFO.IP = defaults.MulticastFO.IP
	}
	if c.MulticastFO.Port == 0 {
		c.MulticastFO.Port = defaults.MulticastFO.Port
	}
	if c.MulticastFO.BufferSize == 0 {
		c.MulticastFO.BufferSize = defaults.MulticastFO.BufferSize
	}
	if c.MulticastFO.SocketRcvBuf == 0 {
		c.MulticastFO.SocketRcvBuf = defaults.MulticastFO.SocketRcvBuf
	}
	if c.MulticastFO.ReadTimeout == 0 {
		c.MulticastFO.ReadTimeout = defaults.MulticastFO.ReadTimeout
	}

	if c.API.BaseURL == "" {
		c.API.BaseURL = defaults.API.BaseURL
	}
	if c.API.Timeout == 0 {
		c.API.Timeout = defaults.API.Timeout
	}

	if c.DataManagement.TokensDir == "" {
		c.DataManagement.TokensDir = defaults.DataManagement.TokensDir
	}
	if c.DataManagement.OutputDir == "" {
		c.DataManagement.OutputDir = defaults.DataManagement.OutputDir
	}
	if c.DataManagement.KeepDays == 0 {
		c.DataManagement.KeepDays = defaults.DataManagement.KeepDays
	}

	// Apply scheduling defaults
	if c.Scheduling.DailyCronStartTime == "" {
		c.Scheduling.DailyCronStartTime = defaults.Scheduling.DailyCronStartTime
	}
	if c.Scheduling.DailyCronEndTime == "" {
		c.Scheduling.DailyCronEndTime = defaults.Scheduling.DailyCronEndTime
	}
	if c.Scheduling.RunMode == "" {
		c.Scheduling.RunMode = defaults.Scheduling.RunMode
	}
}

// ParseScheduleTime parses a time string in "HH:MM" format
func ParseScheduleTime(timeStr string) (hour, minute int, err error) {
	_, err = fmt.Sscanf(timeStr, "%d:%d", &hour, &minute)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid time format '%s', expected HH:MM", timeStr)
	}
	if hour < 0 || hour > 23 || minute < 0 || minute > 59 {
		return 0, 0, fmt.Errorf("invalid time values: hour=%d, minute=%d", hour, minute)
	}
	return hour, minute, nil
}

// GetScheduledStartTime returns today's scheduled start time
func (c *Config) GetScheduledStartTime() (time.Time, error) {
	hour, minute, err := ParseScheduleTime(c.Scheduling.DailyCronStartTime)
	if err != nil {
		return time.Time{}, err
	}
	now := time.Now()
	return time.Date(now.Year(), now.Month(), now.Day(), hour, minute, 0, 0, now.Location()), nil
}

// GetScheduledEndTime returns today's scheduled end time
func (c *Config) GetScheduledEndTime() (time.Time, error) {
	hour, minute, err := ParseScheduleTime(c.Scheduling.DailyCronEndTime)
	if err != nil {
		return time.Time{}, err
	}
	now := time.Now()
	return time.Date(now.Year(), now.Month(), now.Day(), hour, minute, 0, 0, now.Location()), nil
}

// IsContinuousMode returns true if run mode is "continuous"
func (c *Config) IsContinuousMode() bool {
	return c.Scheduling.RunMode == "continuous"
}
