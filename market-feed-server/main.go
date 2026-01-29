// Market Feed Server - Centralized UDP Feed Manager
//
// This application manages multiple stock market UDP feed servers:
// - NSE CM (Capital Market)
// - NSE FO (Futures & Options)
// - NSE INDEX
// - BSE CM (Capital Market)
// - BSE FO (Futures & Options)
// - BSE INDEX
//
// Features:
// - Configurable via .env file
// - CSV and Database saving per segment
// - Market hours enforcement
// - Periodic database sync
// - Graceful shutdown
//
// Usage: go run ./...
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"market-feed-server/config"
	"market-feed-server/database"
	"market-feed-server/indexmap"
	"market-feed-server/segment"
)

// Application holds all application state
type Application struct {
	config   *config.Config
	db       *database.Database
	segments map[config.SegmentType]*segment.Segment
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

func main() {
	// Print banner
	printBanner()

	// Load configuration
	cfg, err := config.Load(".env")
	if err != nil {
		log.Fatalf("❌ Failed to load configuration: %v", err)
	}

	// Load NSE Index token mapping if NSE INDEX is enabled
	if seg, ok := cfg.Segments[config.SegmentNSEINDEX]; ok && seg.Enabled {
		indexMasterPath := cfg.NSEIndexMasterPath
		if indexMasterPath == "" {
			// Default path
			indexMasterPath = "nse_cm_index_master.csv"
		}
		if err := indexmap.GetMapper().LoadFromCSV(indexMasterPath); err != nil {
			log.Printf("⚠️ Failed to load NSE index master: %v", err)
			log.Println("⚠️ NSE INDEX token resolution may not work correctly")
		}
	}

	// Create application context
	ctx, cancel := context.WithCancel(context.Background())

	app := &Application{
		config:   cfg,
		segments: make(map[config.SegmentType]*segment.Segment),
		ctx:      ctx,
		cancel:   cancel,
	}

	// Setup signal handler
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	// Initialize database if any segment has DB saving enabled
	if cfg.HasAnyDBSaveEnabled() {
		log.Println("🔌 Connecting to database...")
		db, err := database.New(cfg.Database)
		if err != nil {
			log.Printf("⚠️ Database connection failed: %v", err)
			log.Println("⚠️ Continuing without database - DB saving disabled")
		} else {
			app.db = db
			log.Println("✅ Database connected successfully")

			// Ensure tables exist for segments with DB saving enabled
			for _, segCfg := range cfg.GetEnabledSegments() {
				if segCfg.SaveDB {
					if err := db.EnsureTable(segCfg.Type); err != nil {
						log.Printf("⚠️ Failed to ensure table for %s: %v", segCfg.Type, err)
					}
				}
			}
		}
	}

	// Create output directory
	if cfg.HasAnyCSVSaveEnabled() {
		if err := os.MkdirAll(cfg.CSVOutputDir, 0755); err != nil {
			log.Printf("⚠️ Failed to create CSV output directory: %v", err)
		}
	}

	// Print configuration summary
	printConfigSummary(cfg)

	// Check market hours
	if !cfg.MarketTime.IsMarketOpen() {
		waitDuration := cfg.MarketTime.TimeUntilMarketOpen()
		if waitDuration > 0 {
			log.Printf("⏰ Market is closed. Opens in %v", waitDuration.Round(time.Minute))
			log.Println("⏳ Waiting for market to open... (Press Ctrl+C to exit)")

			// Wait for market to open or shutdown signal
			select {
			case <-time.After(waitDuration):
				log.Println("🔔 Market is now open!")
			case <-sigChan:
				log.Println("\n🛑 Shutdown signal received before market open")
				return
			}
		} else {
			log.Println("📊 Market has closed for today. Starting anyway for testing...")
		}
	}

	// Start enabled segments
	for _, segCfg := range cfg.GetEnabledSegments() {
		seg := segment.NewSegment(segCfg, cfg)
		if err := seg.Start(); err != nil {
			log.Printf("❌ Failed to start segment %s: %v", segCfg.Type, err)
			continue
		}
		app.segments[segCfg.Type] = seg
	}

	if len(app.segments) == 0 {
		log.Println("❌ No segments started. Exiting...")
		return
	}

	// Start per-segment database sync loops (each segment has its own duration)
	if app.db != nil && cfg.HasAnyDBSaveEnabled() {
		app.startSegmentDBSyncLoops()
	}

	// Start statistics display
	app.wg.Add(1)
	go app.statisticsLoop()

	// Start market close monitor
	app.wg.Add(1)
	go app.marketCloseMonitor()

	log.Println("\n" + strings.Repeat("=", 60))
	log.Println("🚀 Market Feed Server is running!")
	log.Println("📊 Press Ctrl+C to stop")
	log.Println(strings.Repeat("=", 60))

	// Wait for shutdown signal
	<-sigChan
	log.Println("\n🛑 Shutdown signal received...")

	// Graceful shutdown
	app.shutdown()
}

// databaseSyncLoop is DEPRECATED - replaced by startSegmentDBSyncLoops
// Keeping for backward compatibility
func (app *Application) databaseSyncLoop() {
	defer app.wg.Done()
	// This loop is now replaced by per-segment sync loops
	// Just exit immediately
}

// startSegmentDBSyncLoops starts individual DB sync loops for each segment
// Each segment has its own sync duration configured via SEGMENT_*_SAVE_DB_DURATION
func (app *Application) startSegmentDBSyncLoops() {
	for segType, seg := range app.segments {
		segCfg := seg.GetConfig()
		if !segCfg.SaveDB {
			continue
		}

		// Start a goroutine for each segment with its own sync duration
		app.wg.Add(1)
		go app.segmentDBSyncLoop(segType, seg, segCfg.DBSyncDuration)
	}
}

// segmentDBSyncLoop handles DB sync for a single segment with its own duration
func (app *Application) segmentDBSyncLoop(segType config.SegmentType, seg *segment.Segment, duration time.Duration) {
	defer app.wg.Done()

	log.Printf("🔄 DB sync for %s: every %v", segType, duration)

	ticker := time.NewTicker(duration)
	defer ticker.Stop()

	for {
		select {
		case <-app.ctx.Done():
			return
		case <-ticker.C:
			// Check if market is open
			if !app.config.MarketTime.IsMarketOpen() {
				continue
			}

			app.syncSegmentToDatabase(segType, seg)
		}
	}
}

// syncSegmentToDatabase syncs a single segment's data to the database
func (app *Application) syncSegmentToDatabase(segType config.SegmentType, seg *segment.Segment) {
	if app.db == nil {
		return
	}

	// Get all Token -> LTP data
	data := seg.GetTokenLTPs()
	if len(data) == 0 {
		return
	}

	// Save to database
	if err := app.db.SaveTokenLTPData(segType, data); err != nil {
		log.Printf("❌ DB sync failed for %s: %v", segType, err)
	} else {
		log.Printf("💾 DB sync: %s - %d records", segType, len(data))
	}
}

// syncToDatabase syncs all segment data to the database (for final sync on shutdown)
func (app *Application) syncToDatabase() {
	if app.db == nil {
		return
	}

	for segType, seg := range app.segments {
		segCfg := seg.GetConfig()
		if !segCfg.SaveDB {
			continue
		}

		// Get all Token -> LTP data
		data := seg.GetTokenLTPs()
		if len(data) == 0 {
			continue
		}

		// Save to database
		if err := app.db.SaveTokenLTPData(segType, data); err != nil {
			log.Printf("❌ DB sync failed for %s: %v", segType, err)
		} else {
			log.Printf("💾 DB sync: %s - %d records", segType, len(data))
		}
	}
}

// statisticsLoop displays statistics periodically
func (app *Application) statisticsLoop() {
	defer app.wg.Done()

	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-app.ctx.Done():
			return
		case <-ticker.C:
			app.printStatistics()
		}
	}
}

// printStatistics prints current statistics for all segments
func (app *Application) printStatistics() {
	fmt.Println()
	fmt.Println(strings.Repeat("-", 80))
	fmt.Printf("📊 Statistics at %s\n", time.Now().Format("15:04:05"))
	fmt.Println(strings.Repeat("-", 80))

	for segType, seg := range app.segments {
		stats := seg.GetStats()
		packets, messages, saved, compressed, decompressed, errors, lastUpdate := stats.GetStats()
		tokenCount := seg.GetTokenCount()

		fmt.Printf("  %s: Packets=%d, Messages=%d, Tokens=%d, Saved=%d, Errors=%d, Last=%s\n",
			segType,
			packets,
			messages,
			tokenCount,
			saved,
			errors,
			lastUpdate.Format("15:04:05"),
		)
		_ = compressed
		_ = decompressed
	}

	// Market time info
	if app.config.MarketTime.IsMarketOpen() {
		remaining := app.config.MarketTime.TimeUntilMarketClose()
		fmt.Printf("\n  ⏰ Market closes in: %v\n", remaining.Round(time.Minute))
	} else {
		fmt.Println("\n  ⏰ Market is closed")
	}
	fmt.Println(strings.Repeat("-", 80))
}

// marketCloseMonitor monitors market close time and stops operations
func (app *Application) marketCloseMonitor() {
	defer app.wg.Done()

	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-app.ctx.Done():
			return
		case <-ticker.C:
			if !app.config.MarketTime.IsMarketOpen() {
				remaining := app.config.MarketTime.TimeUntilMarketClose()
				if remaining <= 0 {
					log.Println("\n🔔 Market has closed!")
					log.Println("📊 Final sync in progress...")
					app.syncToDatabase()
					log.Println("✅ Operations paused - market closed")
				}
			}
		}
	}
}

// shutdown performs graceful shutdown
func (app *Application) shutdown() {
	log.Println("🔄 Starting graceful shutdown...")

	// Cancel context to stop all goroutines
	app.cancel()

	// Final database sync
	if app.db != nil && app.config.HasAnyDBSaveEnabled() {
		log.Println("💾 Final database sync...")
		app.syncToDatabase()
	}

	// Stop all segments
	for segType, seg := range app.segments {
		log.Printf("🛑 Stopping segment: %s", segType)
		seg.Stop()
	}

	// Close database connection
	if app.db != nil {
		log.Println("🔌 Closing database connection...")
		app.db.Close()
	}

	// Wait for all goroutines to finish
	app.wg.Wait()

	// Print final statistics
	app.printFinalStatistics()

	log.Println("✅ Shutdown complete")
}

// printFinalStatistics prints final statistics
func (app *Application) printFinalStatistics() {
	fmt.Println()
	fmt.Println(strings.Repeat("=", 60))
	fmt.Println("📊 FINAL STATISTICS")
	fmt.Println(strings.Repeat("=", 60))

	for segType, seg := range app.segments {
		stats := seg.GetStats()
		packets, messages, saved, _, _, errors, _ := stats.GetStats()
		tokenCount := seg.GetTokenCount()

		fmt.Printf("\n%s:\n", segType)
		fmt.Printf("  Total Packets: %d\n", packets)
		fmt.Printf("  Total Messages: %d\n", messages)
		fmt.Printf("  Unique Tokens: %d\n", tokenCount)
		fmt.Printf("  Records Saved: %d\n", saved)
		fmt.Printf("  Errors: %d\n", errors)
	}

	fmt.Println(strings.Repeat("=", 60))
}

// printBanner prints the application banner
func printBanner() {
	banner := `
================================================================================
    __  ___           __        __     ______               __   _____                          
   /  |/  /___ ______/ /_____  / /_   / ____/__  ___  ____/ /  / ___/___  ______   _____  _____
  / /|_/ / __ '/ ___/ //_/ _ \/ __/  / /_  / _ \/ _ \/ __  /   \__ \/ _ \/ ___/ | / / _ \/ ___/
 / /  / / /_/ / /  / ,< /  __/ /_   / __/ /  __/  __/ /_/ /   ___/ /  __/ /   | |/ /  __/ /    
/_/  /_/\__,_/_/  /_/|_|\___/\__/  /_/    \___/\___/\__,_/   /____/\___/_/    |___/\___/_/     

================================================================================
              Centralized Stock Market UDP Feed Server
                   NSE CM | NSE FO | NSE INDEX
                   BSE CM | BSE FO | BSE INDEX
================================================================================
`
	fmt.Println(banner)
}

// printConfigSummary prints configuration summary
func printConfigSummary(cfg *config.Config) {
	fmt.Println("\n📋 Configuration Summary:")
	fmt.Println(strings.Repeat("-", 60))
	fmt.Printf("  Market Hours: %s - %s\n", cfg.MarketTime.StartTime, cfg.MarketTime.EndTime)
	fmt.Printf("  CSV Output Dir: %s\n", cfg.CSVOutputDir)

	if cfg.HasAnyDBSaveEnabled() {
		fmt.Printf("  Database: %s@%s:%d/%s\n",
			cfg.Database.Username,
			cfg.Database.Host,
			cfg.Database.Port,
			cfg.Database.Database)
	}

	fmt.Println("\n📊 Enabled Segments:")
	for _, seg := range cfg.GetEnabledSegments() {
		csvStatus := "❌"
		dbStatus := "❌"
		dbDuration := ""
		if seg.SaveCSV {
			csvStatus = "✅"
		}
		if seg.SaveDB {
			dbStatus = "✅"
			dbDuration = fmt.Sprintf(" (sync: %v)", seg.DBSyncDuration)
		}
		fmt.Printf("  • %s (%s:%d) - CSV: %s, DB: %s%s\n",
			seg.Type, seg.MulticastIP, seg.Port, csvStatus, dbStatus, dbDuration)
	}

	if len(cfg.GetEnabledSegments()) == 0 {
		fmt.Println("  ⚠️ No segments enabled!")
	}

	fmt.Println(strings.Repeat("-", 60))
}
