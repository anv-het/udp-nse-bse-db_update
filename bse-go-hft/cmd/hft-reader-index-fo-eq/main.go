// BSE Central HFT Server - Unified EQ, FO, and Index Data Capture
// A high-performance UDP multicast reader that combines all BSE market data feeds
//
// Features:
// - Unified control of EQ (2020), FO (2021), and Index (2011/2012) data
// - Cron-based automatic scheduling for market hours
// - Manual and continuous run modes
// - Per-segment CSV saving control via configuration
// - Zero-copy packet decoding with lock-free ring buffers
// - HFT-grade latency tracking
//
// Usage:
//   go run ./cmd/hft-reader-index-fo-eq/
//   go run ./cmd/hft-reader-index-fo-eq/ -mode continuous
//   go run ./cmd/hft-reader-index-fo-eq/ -mode manual -duration 30m
//
// Build:
//   go build -o hft-central.exe ./cmd/hft-reader-index-fo-eq/

package main

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"bse-go-hft/internal/buffer"
	"bse-go-hft/internal/config"
	"bse-go-hft/internal/decoder"
	"bse-go-hft/internal/receiver"
	"bse-go-hft/internal/saver"
	"bse-go-hft/internal/stats"
	"bse-go-hft/internal/tokens"
	"bse-go-hft/pkg/domain"
)

// CentralStats holds unified statistics for all segments
type CentralStats struct {
	// EQ/FO stats (handled by stats.Tracker)
	tracker *stats.Tracker

	// Index stats
	packets2011 atomic.Uint64
	packets2012 atomic.Uint64
	records2011 atomic.Uint64
	records2012 atomic.Uint64
	indexErrors atomic.Uint64

	startTime time.Time
}

func init() {
	// HFT Optimizations:
	// 1. Set GOGC to 50% (more frequent but smaller GC pauses)
	debug.SetGCPercent(50)

	// 2. Set memory limit to 200MB (slightly higher for combined server)
	debug.SetMemoryLimit(200 * 1024 * 1024)

	// 3. Use all available CPU cores
	runtime.GOMAXPROCS(runtime.NumCPU())
}

func main() {
	// Command-line flags
	configPath := flag.String("config", "config.json", "Path to config file")
	mode := flag.String("mode", "", "Run mode: 'continuous' (cron-based) or 'manual' (override config)")
	duration := flag.Duration("duration", 0, "Run duration for manual mode (e.g., 10s, 1m, 30m). If 0, run until Ctrl+C")
	eqOnly := flag.Bool("eq-only", false, "Enable only Equity (CM) feed")
	foOnly := flag.Bool("fo-only", false, "Enable only F&O (FO) feed")
	indexOnly := flag.Bool("index-only", false, "Enable only Index feed")
	flag.Parse()

	// Load configuration
	cfg := config.LoadOrDefault(*configPath)
	fmt.Printf("📂 Loaded config: %s\n", *configPath)

	// Override run mode from command line if specified
	if *mode != "" {
		cfg.Scheduling.RunMode = *mode
	}

	// Determine which segments to enable for CSV saving
	enableEQ := cfg.SegmentsSaveCSV.CMEnabled
	enableFO := cfg.SegmentsSaveCSV.FOEnabled
	enableIndex := cfg.SegmentsSaveCSV.IndexEnabled

	// Handle -only flags
	if *eqOnly {
		enableEQ, enableFO, enableIndex = true, false, false
	}
	if *foOnly {
		enableEQ, enableFO, enableIndex = false, true, false
	}
	if *indexOnly {
		enableEQ, enableFO, enableIndex = false, false, true
	}

	// If nothing enabled via config, enable all
	if !enableEQ && !enableFO && !enableIndex {
		enableEQ, enableFO, enableIndex = true, true, true
	}

	// Print banner
	printBanner(cfg, enableEQ, enableFO, enableIndex)

	// Check run mode
	if cfg.IsContinuousMode() {
		runContinuousMode(cfg, enableEQ, enableFO, enableIndex)
	} else {
		runManualMode(cfg, enableEQ, enableFO, enableIndex, *duration)
	}
}

// runContinuousMode runs the server with cron-based scheduling
func runContinuousMode(cfg *config.Config, enableEQ, enableFO, enableIndex bool) {
	fmt.Println("\n================================================================================")
	fmt.Println("🔄 CONTINUOUS MODE - CRON-BASED SCHEDULING")
	fmt.Println("================================================================================")
	fmt.Printf("   Start Time: %s\n", cfg.Scheduling.DailyCronStartTime)
	fmt.Printf("   End Time:   %s\n", cfg.Scheduling.DailyCronEndTime)
	fmt.Println("   Server will run daily between these times")
	fmt.Println("   Press Ctrl+C to stop the scheduler")
	fmt.Println()

	// Signal handler for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	for {
		now := time.Now()

		// Get today's scheduled times
		startTime, err := cfg.GetScheduledStartTime()
		if err != nil {
			fmt.Printf("❌ Invalid start time: %v\n", err)
			return
		}
		endTime, err := cfg.GetScheduledEndTime()
		if err != nil {
			fmt.Printf("❌ Invalid end time: %v\n", err)
			return
		}

		// Determine next action
		if now.Before(startTime) {
			// Before market hours - wait until start
			waitDuration := startTime.Sub(now)
			fmt.Printf("⏳ Waiting for market hours... Starting at %s (in %v)\n",
				cfg.Scheduling.DailyCronStartTime, waitDuration.Round(time.Second))

			select {
			case <-time.After(waitDuration):
				// Time to start
			case <-sigChan:
				fmt.Println("\n⏹️  Scheduler stopped by user")
				return
			}
		}

		// Check if we're within market hours
		now = time.Now()
		if now.After(endTime) {
			// After market hours - wait until next day
			nextStart := startTime.Add(24 * time.Hour)
			waitDuration := nextStart.Sub(now)
			fmt.Printf("📴 Market hours ended. Next session at %s tomorrow (in %v)\n",
				cfg.Scheduling.DailyCronStartTime, waitDuration.Round(time.Minute))

			select {
			case <-time.After(waitDuration):
				continue
			case <-sigChan:
				fmt.Println("\n⏹️  Scheduler stopped by user")
				return
			}
		}

		// Within market hours - run until end time
		runDuration := time.Until(endTime)
		if runDuration <= 0 {
			continue
		}

		fmt.Printf("\n🚀 Starting data capture for %v (until %s)\n",
			runDuration.Round(time.Second), cfg.Scheduling.DailyCronEndTime)

		// Create cancellable context for this session
		ctx, cancel := context.WithTimeout(context.Background(), runDuration)

		// Run the capture session
		runCaptureSession(ctx, cfg, enableEQ, enableFO, enableIndex, sigChan)
		cancel()

		// Check if we were interrupted
		select {
		case <-sigChan:
			fmt.Println("\n⏹️  Scheduler stopped by user")
			return
		default:
			fmt.Println("\n✅ Session completed. Waiting for next day...")
		}
	}
}

// runManualMode runs the server until duration expires or Ctrl+C
func runManualMode(cfg *config.Config, enableEQ, enableFO, enableIndex bool, duration time.Duration) {
	fmt.Println("\n================================================================================")
	fmt.Println("🖐️  MANUAL MODE")
	fmt.Println("================================================================================")

	if duration > 0 {
		fmt.Printf("   Duration: %v\n", duration)
	} else {
		fmt.Println("   Duration: Until Ctrl+C")
	}
	fmt.Println()

	// Signal handler
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	// Create context
	var ctx context.Context
	var cancel context.CancelFunc

	if duration > 0 {
		ctx, cancel = context.WithTimeout(context.Background(), duration)
	} else {
		ctx, cancel = context.WithCancel(context.Background())
	}
	defer cancel()

	// Run capture session
	runCaptureSession(ctx, cfg, enableEQ, enableFO, enableIndex, sigChan)
}

// runCaptureSession runs the actual data capture with all enabled segments
func runCaptureSession(
	ctx context.Context,
	cfg *config.Config,
	enableEQ, enableFO, enableIndex bool,
	sigChan chan os.Signal,
) {
	// Initialize statistics
	centralStats := &CentralStats{
		tracker:   stats.NewTracker(),
		startTime: time.Now(),
	}

	// Initialize token map (for EQ/FO)
	tokenMap := domain.NewTokenMap()

	// Load tokens if EQ or FO is enabled
	if enableEQ || enableFO {
		loadTokens(cfg, tokenMap, enableEQ, enableFO)
	}

	// Wait group for all receivers
	var wg sync.WaitGroup

	// Create child context for receivers
	receiverCtx, cancelReceivers := context.WithCancel(ctx)
	defer cancelReceivers()

	// CSV savers
	var eqSaver, foSaver *saver.CSVSaver
	var saver2011, saver2012 *saver.IndexDataSaver
	var err error

	// Start EQ receiver if enabled
	if enableEQ {
		eqSaver, err = saver.NewCSVSaver(cfg.DataManagement.OutputDir, "EQ")
		if err != nil {
			fmt.Printf("❌ Failed to create EQ saver: %v\n", err)
			return
		}
		defer eqSaver.Close()
		centralStats.tracker.SetOutputFile("EQ", eqSaver.FilePath())

		wg.Add(1)
		go func() {
			defer wg.Done()
			runEQFOReceiver(receiverCtx, cfg.MulticastCM, "EQ", tokenMap, eqSaver, centralStats.tracker)
		}()
		fmt.Printf("✅ EQ CSV: %s\n", eqSaver.FilePath())
	}

	// Start FO receiver if enabled
	if enableFO {
		foSaver, err = saver.NewCSVSaver(cfg.DataManagement.OutputDir, "FO")
		if err != nil {
			fmt.Printf("❌ Failed to create FO saver: %v\n", err)
			return
		}
		defer foSaver.Close()
		centralStats.tracker.SetOutputFile("FO", foSaver.FilePath())

		wg.Add(1)
		go func() {
			defer wg.Done()
			runEQFOReceiver(receiverCtx, cfg.MulticastFO, "FO", tokenMap, foSaver, centralStats.tracker)
		}()
		fmt.Printf("✅ FO CSV: %s\n", foSaver.FilePath())
	}

	// Start Index receiver if enabled
	if enableIndex {
		saver2011, err = saver.NewIndexDataSaver(cfg.DataManagement.OutputDir, 2011)
		if err != nil {
			fmt.Printf("❌ Failed to create Index 2011 saver: %v\n", err)
			return
		}
		defer saver2011.Close()

		saver2012, err = saver.NewIndexDataSaver(cfg.DataManagement.OutputDir, 2012)
		if err != nil {
			fmt.Printf("❌ Failed to create Index 2012 saver: %v\n", err)
			return
		}
		defer saver2012.Close()

		wg.Add(1)
		go func() {
			defer wg.Done()
			runIndexReceiver(receiverCtx, cfg.MulticastCM, saver2011, saver2012, centralStats)
		}()
		fmt.Printf("✅ Index 2011 CSV: %s\n", saver2011.GetFilename())
		fmt.Printf("✅ Index 2012 CSV: %s\n", saver2012.GetFilename())
	}

	fmt.Println("\n================================================================================")
	fmt.Println("📡 RECEIVING DATA...")
	fmt.Println("================================================================================")
	fmt.Println()

	// Stats ticker
	statsTicker := time.NewTicker(5 * time.Second)
	defer statsTicker.Stop()

	// Memory sampling ticker
	memTicker := time.NewTicker(100 * time.Millisecond)
	defer memTicker.Stop()

	// Main loop
	for {
		select {
		case <-ctx.Done():
			fmt.Println("\n\n⏹️  Session ending...")
			cancelReceivers()
			wg.Wait()
			printFinalReport(centralStats, enableEQ, enableFO, enableIndex, eqSaver, foSaver, saver2011, saver2012, tokenMap)
			return

		case <-sigChan:
			fmt.Println("\n\n⏹️  Shutting down (Ctrl+C)...")
			cancelReceivers()
			wg.Wait()
			printFinalReport(centralStats, enableEQ, enableFO, enableIndex, eqSaver, foSaver, saver2011, saver2012, tokenMap)
			return

		case <-statsTicker.C:
			printLiveStats(centralStats, enableEQ, enableFO, enableIndex)

		case <-memTicker.C:
			centralStats.tracker.SampleSystem()
		}
	}
}

// loadTokens loads token files for EQ/FO segments
func loadTokens(cfg *config.Config, tokenMap *domain.TokenMap, enableEQ, enableFO bool) {
	tokenMgr := tokens.NewManager(cfg.DataManagement.TokensDir, cfg.API.BaseURL)

	fmt.Println("\n================================================================================")
	fmt.Println("📥 TOKEN FILE MANAGEMENT")
	fmt.Println("================================================================================")
	fmt.Printf("   API: %s\n", cfg.API.BaseURL)
	fmt.Printf("   Target Date: Previous trading day\n")

	if enableEQ {
		fmt.Println("\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
		fmt.Println("📊 BHAVCOPY (Equity Cash - Port 26001)")
		fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
		if err := tokenMgr.LoadBhavCopy(tokenMap); err != nil {
			fmt.Printf("⚠️  Warning: Failed to load BhavCopy: %v\n", err)
		}
	}

	if enableFO {
		fmt.Println("\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
		fmt.Println("📊 CONTRACT MASTER (F&O Derivatives - Port 26002)")
		fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
		if err := tokenMgr.LoadContractMaster(tokenMap); err != nil {
			fmt.Printf("⚠️  Warning: Failed to load Contract Master: %v\n", err)
		}
	}

	fmt.Println("\n================================================================================")
	fmt.Println("📋 TOKEN MAPPING SUMMARY")
	fmt.Println("================================================================================")
	fmt.Printf("✅ Total tokens loaded: %d\n", tokenMap.Len())
}

// runEQFOReceiver runs a multicast receiver for EQ or FO segment
func runEQFOReceiver(
	ctx context.Context,
	mcConfig config.MulticastConfig,
	segment string,
	tokenMap *domain.TokenMap,
	csvSaver *saver.CSVSaver,
	tracker *stats.Tracker,
) {
	// Create ring buffer for lock-free packet passing
	ringBuf := buffer.NewRingBuffer(buffer.DefaultRingSize, buffer.DefaultPacketSize)

	// Create decoder
	dec := decoder.NewDecoder()

	// Packet handler: push to ring buffer
	handler := func(data []byte, length int, _ time.Time) {
		ringBuf.TryPush(data, length)
	}

	// Create receiver
	rcvConfig := receiver.Config{
		MulticastIP:  mcConfig.IP,
		Port:         mcConfig.Port,
		BufferSize:   mcConfig.BufferSize,
		SocketRcvBuf: mcConfig.SocketRcvBuf,
		ReadTimeout:  mcConfig.ReadTimeout,
	}

	rcv := receiver.NewMulticastReceiver(rcvConfig, handler)

	fmt.Printf("🔌 Connecting to %s feed (%s:%d)...\n", segment, mcConfig.IP, mcConfig.Port)

	if err := rcv.Connect(); err != nil {
		fmt.Printf("❌ Failed to connect %s: %v\n", segment, err)
		return
	}
	defer rcv.Close()

	fmt.Printf("   ✅ %s Connected!\n", segment)

	// Start receiver in goroutine
	go func() {
		rcv.ReceiveLoop(ctx)
	}()

	// Drop tracking ticker
	dropTicker := time.NewTicker(1 * time.Second)
	defer dropTicker.Stop()

	// Idle counter for adaptive sleeping
	idleCount := 0

	// Process packets from ring buffer
	for {
		select {
		case <-ctx.Done():
			tracker.RecordRingDrops(segment, ringBuf.GetStats().DropCount)
			return
		case <-dropTicker.C:
			tracker.RecordRingDrops(segment, ringBuf.GetStats().DropCount)
		default:
		}

		data, length, ok := ringBuf.TryPop()
		if !ok {
			idleCount++
			if idleCount < 100 {
				runtime.Gosched()
			} else if idleCount < 1000 {
				time.Sleep(1 * time.Microsecond)
			} else {
				time.Sleep(100 * time.Microsecond)
			}
			continue
		}

		idleCount = 0

		decodeStart := time.Now()
		records, count, err := dec.Decode(data, length)
		if err != nil {
			continue
		}

		decodeLatency := time.Since(decodeStart).Nanoseconds()
		tracker.RecordDecodeLatency(decodeLatency)
		tracker.RecordPacket(segment, length, count)

		processStart := time.Now()

		for i := 0; i < count; i++ {
			rec := &records[i]
			tracker.TrackSequence(rec.Token, rec.SequenceNum)

			contract, found := tokenMap.Get(rec.Token)
			if !found {
				tracker.TrackMissedToken(rec.Token)
				continue
			}

			quote := &domain.Quote{
				Timestamp:   rec.Timestamp,
				Token:       rec.Token,
				Symbol:      contract.Symbol,
				SymbolName:  contract.SymbolName,
				Expiry:      contract.Expiry,
				OptionType:  contract.OptionType,
				StrikePrice: contract.StrikePrice,
				LTP:         rec.LTP,
				Open:        rec.Open,
				High:        rec.High,
				Low:         rec.Low,
				PrevClose:   rec.PrevClose,
				ATP:         rec.ATP,
				Volume:      rec.Volume,
				Turnover:    rec.Turnover,
				LotSize:     int(rec.LotSize),
				SequenceNum: rec.SequenceNum,
				Segment:     segment,
				BidPrices:   rec.BidPrices,
				BidQtys:     rec.BidQtys,
				AskPrices:   rec.AskPrices,
				AskQtys:     rec.AskQtys,
			}

			saveStart := time.Now()
			if err := csvSaver.Save(quote); err == nil {
				tracker.RecordSaveLatency(time.Since(saveStart).Nanoseconds())
				tracker.RecordQuote(segment)
			}
		}

		processLatency := time.Since(processStart).Nanoseconds()
		tracker.RecordProcessLatency(processLatency)
	}
}

// runIndexReceiver receives and processes index packets (Types 2011/2012)
func runIndexReceiver(
	ctx context.Context,
	mcConfig config.MulticastConfig,
	saver2011 *saver.IndexDataSaver,
	saver2012 *saver.IndexDataSaver,
	stats *CentralStats,
) {
	// Create decoder
	dec := decoder.NewDecoder()

	// Resolve multicast address (Index uses same port as EQ - port 26001)
	addr, err := net.ResolveUDPAddr("udp", fmt.Sprintf("%s:%d", mcConfig.IP, mcConfig.Port))
	if err != nil {
		fmt.Printf("❌ Failed to resolve Index address: %v\n", err)
		return
	}

	// Create multicast connection
	conn, err := net.ListenMulticastUDP("udp", nil, addr)
	if err != nil {
		fmt.Printf("❌ Failed to create Index connection: %v\n", err)
		return
	}
	defer conn.Close()

	// Set read buffer
	conn.SetReadBuffer(4 * 1024 * 1024)

	fmt.Printf("🔌 Connecting to Index feed (%s:%d)...\n", mcConfig.IP, mcConfig.Port)
	fmt.Println("   ✅ Index Connected!")

	buf := make([]byte, 2048)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Set read deadline
		conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))

		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			continue
		}

		if n < 10 {
			continue
		}

		msgType := binary.LittleEndian.Uint16(buf[8:10])

		if msgType == 2011 {
			indices, err := dec.DecodeMsgType2011(buf, n)
			if err != nil {
				stats.indexErrors.Add(1)
				continue
			}

			stats.packets2011.Add(1)
			stats.records2011.Add(uint64(len(indices)))

			for _, idx := range indices {
				saver2011.Save(idx)
			}
		} else if msgType == 2012 {
			indices, err := dec.DecodeMsgType2012(buf, n)
			if err != nil {
				stats.indexErrors.Add(1)
				continue
			}

			stats.packets2012.Add(1)
			stats.records2012.Add(uint64(len(indices)))

			for _, idx := range indices {
				saver2012.Save(idx)
			}
		}
		// Ignore other message types (2020, 2021 are handled by EQ/FO receivers)
	}
}

// printLiveStats prints live statistics
func printLiveStats(stats *CentralStats, enableEQ, enableFO, enableIndex bool) {
	elapsed := time.Since(stats.startTime).Seconds()

	var parts []string

	if enableEQ || enableFO {
		// Get EQ/FO stats from tracker
		parts = append(parts, fmt.Sprintf("[%.0fs]", elapsed))
	}

	if enableIndex {
		p2011 := stats.packets2011.Load()
		p2012 := stats.packets2012.Load()
		r2011 := stats.records2011.Load()
		r2012 := stats.records2012.Load()
		parts = append(parts, fmt.Sprintf("Index: Pkts=%d (2011:%d 2012:%d) Recs=%d",
			p2011+p2012, p2011, p2012, r2011+r2012))
	}

	if len(parts) > 0 {
		// For EQ/FO, we rely on tracker's live stats which are printed separately
		if enableIndex && !enableEQ && !enableFO {
			fmt.Println(parts[0], parts[1])
		} else if enableIndex {
			// Print index stats alongside EQ/FO stats
			stats.tracker.PrintLiveStats(0) // Token count not needed for index-only stats
		} else {
			stats.tracker.PrintLiveStats(0)
		}
	}
}

// printFinalReport prints the final statistics report
func printFinalReport(
	stats *CentralStats,
	enableEQ, enableFO, enableIndex bool,
	eqSaver, foSaver *saver.CSVSaver,
	saver2011, saver2012 *saver.IndexDataSaver,
	tokenMap *domain.TokenMap,
) {
	elapsed := time.Since(stats.startTime)

	fmt.Println("\n================================================================================")
	fmt.Println("📊 FINAL REPORT - BSE CENTRAL HFT SERVER")
	fmt.Println("================================================================================")
	fmt.Printf("Runtime:         %v\n", elapsed.Round(time.Second))
	fmt.Printf("Start Time:      %s\n", stats.startTime.Format("2006-01-02 15:04:05"))
	fmt.Printf("End Time:        %s\n", time.Now().Format("2006-01-02 15:04:05"))

	if enableEQ || enableFO {
		fmt.Println("\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
		fmt.Println("📈 EQ/FO STATISTICS")
		fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
		stats.tracker.PrintFinalReport(tokenMap.Len())
	}

	if enableIndex {
		fmt.Println("\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
		fmt.Println("📉 INDEX STATISTICS (Types 2011/2012)")
		fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
		fmt.Printf("\n📦 PACKETS:\n")
		fmt.Printf("  Type 2011:     %d (Critical Indices - 1s freq)\n", stats.packets2011.Load())
		fmt.Printf("  Type 2012:     %d (Regular Indices - 8s freq)\n", stats.packets2012.Load())
		fmt.Printf("  Total:         %d\n", stats.packets2011.Load()+stats.packets2012.Load())
		fmt.Printf("\n📝 RECORDS:\n")
		fmt.Printf("  Type 2011:     %d\n", stats.records2011.Load())
		fmt.Printf("  Type 2012:     %d\n", stats.records2012.Load())
		fmt.Printf("  Total:         %d\n", stats.records2011.Load()+stats.records2012.Load())
		fmt.Printf("\n❌ ERRORS:       %d\n", stats.indexErrors.Load())
	}

	fmt.Println("\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println("📁 OUTPUT FILES")
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")

	if enableEQ && eqSaver != nil {
		fmt.Printf("  [EQ]    %s\n", eqSaver.FilePath())
	}
	if enableFO && foSaver != nil {
		fmt.Printf("  [FO]    %s\n", foSaver.FilePath())
	}
	if enableIndex {
		if saver2011 != nil {
			fmt.Printf("  [2011]  %s (%d rows)\n", saver2011.GetFilename(), saver2011.GetRowCount())
		}
		if saver2012 != nil {
			fmt.Printf("  [2012]  %s (%d rows)\n", saver2012.GetFilename(), saver2012.GetRowCount())
		}
	}

	fmt.Println("================================================================================")
}

// printBanner prints the startup banner
func printBanner(cfg *config.Config, enableEQ, enableFO, enableIndex bool) {
	// Build segments string
	var segments []string
	if enableEQ {
		segments = append(segments, "EQ")
	}
	if enableFO {
		segments = append(segments, "FO")
	}
	if enableIndex {
		segments = append(segments, "Index")
	}
	segmentStr := "None"
	if len(segments) > 0 {
		segmentStr = ""
		for i, s := range segments {
			if i > 0 {
				segmentStr += " + "
			}
			segmentStr += s
		}
	}

	modeStr := "Manual (Ctrl+C to stop)"
	if cfg.IsContinuousMode() {
		modeStr = fmt.Sprintf("Continuous (%s - %s)",
			cfg.Scheduling.DailyCronStartTime, cfg.Scheduling.DailyCronEndTime)
	}

	fmt.Println("================================================================================")
	fmt.Println("       BSE CENTRAL HFT SERVER - UNIFIED EQ + FO + INDEX PIPELINE")
	fmt.Println("================================================================================")
	fmt.Printf("Start Time:      %s\n", time.Now().Format("2006-01-02 15:04:05"))
	fmt.Printf("Segments:        %s\n", segmentStr)
	fmt.Printf("Run Mode:        %s\n", modeStr)
	fmt.Printf("EQ Multicast:    %s:%d (Equity Cash + Index)\n", cfg.MulticastCM.IP, cfg.MulticastCM.Port)
	fmt.Printf("FO Multicast:    %s:%d (F&O Derivatives)\n", cfg.MulticastFO.IP, cfg.MulticastFO.Port)
	fmt.Printf("Output Dir:      %s\n", cfg.DataManagement.OutputDir)
	fmt.Printf("GOMAXPROCS:      %d\n", runtime.GOMAXPROCS(0))
	fmt.Println("================================================================================")
}
