// Package segment handles individual market segment operations
package segment

import (
	"encoding/csv"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"market-feed-server/config"
	"market-feed-server/decoder"
	"market-feed-server/indexmap"
	"market-feed-server/models"
)

// Segment represents a market segment handler
type Segment struct {
	config     *config.SegmentConfig
	appConfig  *config.Config
	decoder    *decoder.Decoder
	tokenLTPs  *models.TokenLTPMap
	stats      *models.SegmentStats
	csvFile    *os.File
	csvWriter  *csv.Writer
	csvMutex   sync.Mutex
	packetChan chan []byte
	stopChan   chan struct{}
	wg         sync.WaitGroup
	running    bool
	mu         sync.RWMutex
}

// NewSegment creates a new segment handler
func NewSegment(segConfig *config.SegmentConfig, appConfig *config.Config) *Segment {
	return &Segment{
		config:     segConfig,
		appConfig:  appConfig,
		decoder:    decoder.NewDecoder(segConfig.Type),
		tokenLTPs:  models.NewTokenLTPMap(),
		stats:      models.NewSegmentStats(),
		packetChan: make(chan []byte, 1000),
		stopChan:   make(chan struct{}),
	}
}

// Start starts the segment handler
func (s *Segment) Start() error {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return fmt.Errorf("segment %s is already running", s.config.Type)
	}
	s.running = true
	s.mu.Unlock()

	// Initialize CSV if enabled
	if s.config.SaveCSV {
		if err := s.initializeCSV(); err != nil {
			return fmt.Errorf("failed to initialize CSV for %s: %w", s.config.Type, err)
		}
	}

	// Start packet processor
	s.wg.Add(1)
	go s.processPackets()

	// Start UDP listener
	s.wg.Add(1)
	go s.listenUDP()

	log.Printf("✅ Started segment: %s (IP: %s, Port: %d)",
		s.config.Type, s.config.MulticastIP, s.config.Port)

	return nil
}

// Stop stops the segment handler
func (s *Segment) Stop() {
	s.mu.Lock()
	if !s.running {
		s.mu.Unlock()
		return
	}
	s.running = false
	s.mu.Unlock()

	close(s.stopChan)
	s.wg.Wait()

	// Close CSV file
	s.csvMutex.Lock()
	if s.csvWriter != nil {
		s.csvWriter.Flush()
	}
	if s.csvFile != nil {
		s.csvFile.Close()
	}
	s.csvMutex.Unlock()

	log.Printf("🛑 Stopped segment: %s", s.config.Type)
}

// GetTokenLTPs returns all Token -> LTP mappings
func (s *Segment) GetTokenLTPs() []models.TokenLTP {
	return s.tokenLTPs.GetAll()
}

// GetTokenCount returns the number of tokens in the map
func (s *Segment) GetTokenCount() int {
	return s.tokenLTPs.Count()
}

// GetStats returns segment statistics
func (s *Segment) GetStats() *models.SegmentStats {
	return s.stats
}

// GetConfig returns segment configuration
func (s *Segment) GetConfig() *config.SegmentConfig {
	return s.config
}

// initializeCSV initializes the CSV file for this segment
func (s *Segment) initializeCSV() error {
	// Create output directory
	if err := os.MkdirAll(s.appConfig.CSVOutputDir, 0755); err != nil {
		return fmt.Errorf("failed to create csv directory: %w", err)
	}

	// Create CSV file
	timestamp := time.Now().Format("20060102_150405")
	filename := filepath.Join(s.appConfig.CSVOutputDir,
		fmt.Sprintf("%s_%s.csv", s.config.Type, timestamp))

	file, err := os.Create(filename)
	if err != nil {
		return fmt.Errorf("failed to create csv file: %w", err)
	}

	s.csvFile = file
	s.csvWriter = csv.NewWriter(file)

	// Write headers
	headers := []string{
		"Timestamp",
		"Token",
		"BookType",
		"TradingStatus",
		"VolumeTradedToday",
		"LastTradedPrice",
		"NetChangeIndicator",
		"NetPriceChange",
		"LastTradeQuantity",
		"LastTradeTime",
		"AverageTradePrice",
		"TotalBuyQuantity",
		"TotalSellQuantity",
		"ClosingPrice",
		"OpenPrice",
		"HighPrice",
		"LowPrice",
		"BestBuyPrice_1",
		"BestBuyQty_1",
		"BestSellPrice_1",
		"BestSellQty_1",
		"BestBuyPrice_2",
		"BestBuyQty_2",
		"BestSellPrice_2",
		"BestSellQty_2",
		"BestBuyPrice_3",
		"BestBuyQty_3",
		"BestSellPrice_3",
		"BestSellQty_3",
		"BestBuyPrice_4",
		"BestBuyQty_4",
		"BestSellPrice_4",
		"BestSellQty_4",
		"BestBuyPrice_5",
		"BestBuyQty_5",
		"BestSellPrice_5",
		"BestSellQty_5",
	}

	if err := s.csvWriter.Write(headers); err != nil {
		return fmt.Errorf("failed to write csv headers: %w", err)
	}
	s.csvWriter.Flush()

	log.Printf("📁 CSV initialized: %s", filename)
	return nil
}

// listenUDP listens for UDP packets on the configured multicast address
func (s *Segment) listenUDP() {
	defer s.wg.Done()

	addr := &net.UDPAddr{
		IP:   net.ParseIP(s.config.MulticastIP),
		Port: s.config.Port,
	}

	conn, err := net.ListenMulticastUDP("udp4", nil, addr)
	if err != nil {
		log.Printf("❌ Failed to join multicast for %s: %v", s.config.Type, err)
		return
	}
	defer conn.Close()

	// Set read buffer size (2MB)
	conn.SetReadBuffer(2 * 1024 * 1024)

	log.Printf("📡 Listening on %s:%d for %s",
		s.config.MulticastIP, s.config.Port, s.config.Type)

	buffer := make([]byte, 2048)

	for {
		select {
		case <-s.stopChan:
			return
		default:
			// Set read deadline to allow checking stop channel
			conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))

			n, _, err := conn.ReadFromUDP(buffer)
			if err != nil {
				if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
					continue
				}
				continue
			}

			s.stats.IncrementPacketCount()

			// Check if compressed
			if decoder.IsCompressed(buffer[:n]) {
				s.stats.IncrementCompressedCount()
			}

			// Send packet to processing channel
			data := make([]byte, n)
			copy(data, buffer[:n])

			select {
			case s.packetChan <- data:
			default:
				// Channel full, skip packet
			}
		}
	}
}

// processPackets processes packets from the channel
func (s *Segment) processPackets() {
	defer s.wg.Done()

	for {
		select {
		case <-s.stopChan:
			return
		case data := <-s.packetChan:
			s.processPacket(data)
		}
	}
}

// processPacket decodes and processes a single packet
func (s *Segment) processPacket(data []byte) {
	// Check market hours before processing
	if !s.appConfig.MarketTime.IsMarketOpen() {
		return
	}

	// Decode packet - use appropriate decoder based on segment type
	var marketDataList []models.MarketData
	var err error

	// Check if this is a BSE segment (BSE_CM, BSE_FO, BSE_INDEX)
	if s.isBSESegment() {
		// BSE packets are NOT compressed - decode directly
		if s.config.Type == config.SegmentBSEINDEX {
			// BSE INDEX uses message types 2011/2012
			marketDataList, err = s.decoder.DecodeBSEIndexPacket(data, len(data))
		} else {
			// BSE CM/FO uses message types 2020/2021
			marketDataList, err = s.decoder.DecodeBSEPacket(data, len(data))
		}
	} else {
		// NSE packets may be LZO compressed
		marketDataList, err = s.decoder.DecodePacket(data)
	}

	if err != nil {
		s.stats.IncrementDecompressionErrors()
		return
	}

	if len(marketDataList) == 0 {
		return
	}

	s.stats.IncrementDecompressedCount()
	s.stats.IncrementMessageCount()

	for _, md := range marketDataList {
		// For NSE INDEX, resolve token from index name
		if s.config.Type == config.SegmentNSEINDEX && md.Token == 0 && md.IndexName != "" {
			if token, ok := indexmap.GetMapper().GetTokenByName(md.IndexName); ok {
				md.Token = token
			}
		}

		// Update Token -> LTP map (skip if token is 0)
		if md.Token > 0 {
			ltp := float64(md.LastTradedPrice) / 100.0
			s.tokenLTPs.Set(md.Token, ltp)
		}

		// Export to CSV if enabled and within market hours
		if s.config.SaveCSV && s.appConfig.MarketTime.IsMarketOpen() {
			s.exportToCSV(&md)
		}

		s.stats.IncrementRecordsSaved()
	}
}

// isBSESegment returns true if this segment is a BSE segment
func (s *Segment) isBSESegment() bool {
	return s.config.Type == config.SegmentBSECM ||
		s.config.Type == config.SegmentBSEFO ||
		s.config.Type == config.SegmentBSEINDEX
}

// exportToCSV exports market data to CSV file
func (s *Segment) exportToCSV(md *models.MarketData) {
	s.csvMutex.Lock()
	defer s.csvMutex.Unlock()

	if s.csvWriter == nil {
		return
	}

	timestamp := time.Now().Format("2006-01-02 15:04:05.000")

	// Convert prices from paise to rupees
	ltpRupees := float64(md.LastTradedPrice) / 100.0
	avgPriceRupees := float64(md.AverageTradePrice) / 100.0
	closePriceRupees := float64(md.ClosingPrice) / 100.0
	openPriceRupees := float64(md.OpenPrice) / 100.0
	highPriceRupees := float64(md.HighPrice) / 100.0
	lowPriceRupees := float64(md.LowPrice) / 100.0
	netChangeRupees := float64(md.NetPriceChangeFromClosingPrice) / 100.0

	// Extract buy and sell prices (first 5 levels of each)
	var buyPrices [5]float64
	var buyQtys [5]int64
	var sellPrices [5]float64
	var sellQtys [5]int64

	buyIdx := 0
	sellIdx := 0

	for i := 0; i < 10; i++ {
		if md.MBPData[i].BbBuySellFlag == 0 && buyIdx < 5 { // Buy order
			buyPrices[buyIdx] = float64(md.MBPData[i].Price) / 100.0
			buyQtys[buyIdx] = md.MBPData[i].Quantity
			buyIdx++
		} else if md.MBPData[i].BbBuySellFlag == 1 && sellIdx < 5 { // Sell order
			sellPrices[sellIdx] = float64(md.MBPData[i].Price) / 100.0
			sellQtys[sellIdx] = md.MBPData[i].Quantity
			sellIdx++
		}
	}

	record := []string{
		timestamp,
		fmt.Sprintf("%d", md.Token),
		fmt.Sprintf("%d", md.BookType),
		fmt.Sprintf("%d", md.TradingStatus),
		fmt.Sprintf("%d", md.VolumeTradedToday),
		fmt.Sprintf("%.2f", ltpRupees),
		fmt.Sprintf("%c", md.NetChangeIndicator),
		fmt.Sprintf("%.2f", netChangeRupees),
		fmt.Sprintf("%d", md.LastTradeQuantity),
		fmt.Sprintf("%d", md.LastTradeTime),
		fmt.Sprintf("%.2f", avgPriceRupees),
		fmt.Sprintf("%d", md.TotalBuyQuantity),
		fmt.Sprintf("%d", md.TotalSellQuantity),
		fmt.Sprintf("%.2f", closePriceRupees),
		fmt.Sprintf("%.2f", openPriceRupees),
		fmt.Sprintf("%.2f", highPriceRupees),
		fmt.Sprintf("%.2f", lowPriceRupees),
		fmt.Sprintf("%.2f", buyPrices[0]),
		fmt.Sprintf("%d", buyQtys[0]),
		fmt.Sprintf("%.2f", sellPrices[0]),
		fmt.Sprintf("%d", sellQtys[0]),
		fmt.Sprintf("%.2f", buyPrices[1]),
		fmt.Sprintf("%d", buyQtys[1]),
		fmt.Sprintf("%.2f", sellPrices[1]),
		fmt.Sprintf("%d", sellQtys[1]),
		fmt.Sprintf("%.2f", buyPrices[2]),
		fmt.Sprintf("%d", buyQtys[2]),
		fmt.Sprintf("%.2f", sellPrices[2]),
		fmt.Sprintf("%d", sellQtys[2]),
		fmt.Sprintf("%.2f", buyPrices[3]),
		fmt.Sprintf("%d", buyQtys[3]),
		fmt.Sprintf("%.2f", sellPrices[3]),
		fmt.Sprintf("%d", sellQtys[3]),
		fmt.Sprintf("%.2f", buyPrices[4]),
		fmt.Sprintf("%d", buyQtys[4]),
		fmt.Sprintf("%.2f", sellPrices[4]),
		fmt.Sprintf("%d", sellQtys[4]),
	}

	s.csvWriter.Write(record)
	s.csvWriter.Flush()
}
