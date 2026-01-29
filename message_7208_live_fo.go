// NSE FO Message 7208 - BCAST_ONLY_MBP (Market By Price - MOST IMPORTANT)
// This is the most critical FO message containing order book depth data
//
// Structure: BCAST_HEADER(40) + NoOfRecords(2) + INTERACTIVE_ONLY_MBP_DATA[2]
// Packet Size: 470 bytes
// Each record: 214 bytes, exactly 2 records per packet
//
// Contains:
// - Token, Last Traded Price, Volume
// - Best 5 Bid/Ask levels with quantities
// - Open, High, Low, Close prices
// - Total buy/sell quantities
//
// Usage: go run message_7208_live.go ..\test\lzo_decompressor_safe.go

package main

import (
	"encoding/binary"
	"encoding/csv"
	"fmt"
	"math"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Message7208 - BCAST_ONLY_MBP structure
type Message7208 struct {
	Token                          uint32  // Token number
	BookType                       uint16  // Book type
	TradingStatus                  uint16  // Trading status
	VolumeTradedToday              uint32  // Total volume traded
	LastTradedPrice                uint32  // LTP (divide by 100)
	NetChangeIndicator             byte    // Net change indicator
	VolTrdTodayExcdIndc            byte    // Volume exceeded indicator
	NetPriceChangeFromClosingPrice uint32  // Net price change
	LastTradeQuantity              uint32  // Last trade quantity
	LastTradeTime                  uint32  // Last trade time
	AverageTradePrice              uint32  // Average trade price
	AuctionNumber                  uint16  // Auction number
	AuctionStatus                  uint16  // Auction status
	InitiatorType                  uint16  // Initiator type
	InitiatorPrice                 uint32  // Initiator price
	InitiatorQuantity              uint32  // Initiator quantity
	AuctionPrice                   uint32  // Auction price
	AuctionQuantity                uint32  // Auction quantity
	BestBidPrice                   float64 // Best bid price (derived)
	BestAskPrice                   float64 // Best ask price (derived)
	BidAskSpread                   float64 // Bid-ask spread
	BidLevels                      int     // Number of bid levels
	AskLevels                      int     // Number of ask levels
	BbTotalBuyFlag                 uint16  // Total buy flag
	BbTotalSellFlag                uint16  // Total sell flag
	TotalBuyQuantity               float64 // Total buy quantity
	TotalSellQuantity              float64 // Total sell quantity
	ClosingPrice                   uint32  // Closing price
	OpenPrice                      uint32  // Open price
	HighPrice                      uint32  // High price
	LowPrice                       uint32  // Low price
}

// MBP_INFORMATION - Market by Price level data
type MBP_INFORMATION struct {
	Quantity       uint32
	Price          uint32
	NumberOfOrders uint16
	BbBuySellFlag  uint16
}

// Global variables
var (
	csvFile      *os.File
	csvWriter    *csv.Writer
	csvMutex     sync.Mutex
	packetCount  int64
	parsedCount  int64
	shutdownChan chan bool
)

func main() {
	fmt.Println("================================================================================")
	fmt.Println("NSE FO Message 7208 - BCAST_ONLY_MBP (Market By Price)")
	fmt.Println("================================================================================")
	fmt.Println("📊 MOST IMPORTANT MESSAGE for FO market data")
	fmt.Println("📈 Contains: Order book depth (5 bid/ask levels), OHLC, Volume")
	fmt.Println("🎯 Market: Futures & Options (FO)")
	fmt.Println("================================================================================\n")

	shutdownChan = make(chan bool)

	// Create output directory
	if err := os.MkdirAll("csv_output", 0755); err != nil {
		fmt.Printf("❌ Error creating csv_output directory: %v\n", err)
		return
	}

	// Initialize CSV file
	timestamp := time.Now().Format("20060102_150405")
	filename := filepath.Join("csv_output", fmt.Sprintf("message_7208_%s.csv", timestamp))

	file, err := os.Create(filename)
	if err != nil {
		fmt.Printf("❌ Error creating CSV file: %v\n", err)
		return
	}
	csvFile = file
	defer csvFile.Close()

	csvWriter = csv.NewWriter(csvFile)
	defer csvWriter.Flush()

	// Write CSV headers
	headers := []string{
		"Timestamp", "Token", "BookType", "TradingStatus",
		"VolumeTradedToday", "LastTradedPrice", "NetChangeIndicator",
		"NetPriceChange", "LastTradeQuantity", "LastTradeTime",
		"AverageTradePrice", "BestBidPrice", "BestAskPrice", "BidAskSpread",
		"BidLevels", "AskLevels", "TotalBuyQuantity", "TotalSellQuantity",
		"OpenPrice", "HighPrice", "LowPrice", "ClosingPrice",
	}
	csvWriter.Write(headers)
	csvWriter.Flush()

	fmt.Printf("📁 CSV Output: %s\n\n", filename)

	// Setup signal handler
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	// Start UDP listener
	go startUDPListener()

	// Wait for Ctrl+C
	<-sigChan
	fmt.Println("\n\n🛑 Shutdown signal received...")
	close(shutdownChan)
	time.Sleep(1 * time.Second)

	// Print statistics
	fmt.Printf("\n📊 Final Statistics:\n")
	fmt.Printf("  Total Packets: %d\n", atomic.LoadInt64(&packetCount))
	fmt.Printf("  Parsed Records: %d\n", atomic.LoadInt64(&parsedCount))
	fmt.Printf("  CSV File: %s\n", filename)
	fmt.Println("\n✅ Shutdown complete")
}

func startUDPListener() {
	//multicastIP := "233.1.2.5"
	multicastIP := "233.1.2.5"
	port := 34330

	addr := &net.UDPAddr{
		IP:   net.ParseIP(multicastIP),
		Port: port,
	}

	conn, err := net.ListenMulticastUDP("udp4", nil, addr)
	if err != nil {
		fmt.Printf("❌ Failed to join multicast: %v\n", err)
		return
	}
	defer conn.Close()

	conn.SetReadBuffer(2 * 1024 * 1024)
	fmt.Printf("✅ Listening on %s:%d\n", multicastIP, port)
	fmt.Println("📊 Receiving FO Market By Price data...\n")

	buffer := make([]byte, 2048)

	for {
		select {
		case <-shutdownChan:
			return
		default:
			n, _, err := conn.ReadFromUDP(buffer)
			if err != nil {
				continue
			}

			atomic.AddInt64(&packetCount, 1)
			data := make([]byte, n)
			copy(data, buffer[:n])
			processPacket(data)
		}
	}
}

func processPacket(data []byte) {
	if len(data) < 6 {
		return
	}

	// Extract compressed data
	cPackData := data[4:]
	if len(cPackData) < 2 {
		return
	}

	iCompLen := binary.BigEndian.Uint16(cPackData[0:2])

	var finalData []byte
	if iCompLen > 0 {
		// Compressed packet
		offset := 2
		if offset+int(iCompLen) > len(cPackData) {
			return
		}

		compressedPacket := cPackData[offset : offset+int(iCompLen)]
		decompressedData := make([]byte, 10240)
		decompLen, err := DecompressUltra(compressedPacket, decompressedData)
		if err != nil {
			return
		}
		finalData = decompressedData[:decompLen]
	} else {
		finalData = cPackData[2:]
	}

	// FO broadcast: BCAST_HEADER starts at offset 0 (no 8-byte skip needed)
	// TransactionCode is at offset 6-8 in BCAST_HEADER
	// CRITICAL FIX: Per NSE documentation (Page 152):
	// "Inside the broadcast data, the first 8 bytes before the message header / broadcast header should be ignored.
	//  The message header / broadcast header starts from the 9th byte."
	// So we need to skip first 8 bytes after decompression

	if len(finalData) < 28 { // Need at least 8 (skip) + 20 (min header)
		return
	}

	// Skip first 8 bytes - BCAST_HEADER starts at byte 8 (0-indexed)
	finalData = finalData[8:]

	// Now BCAST_HEADER is at offset 0
	// For broadcast messages, TransactionCode is in BCAST_HEADER at offset 10-12
	messageCode := binary.BigEndian.Uint16(finalData[10:12])

	// Debug: Show first 10 packets
	currentCount := atomic.LoadInt64(&packetCount)
	if currentCount <= 10 {
		fmt.Printf("📦 Packet %d: Message Code = %d (looking for 7208)\n",
			currentCount, messageCode)
	}

	if messageCode != 7208 {
		return
	}

	// Parse message 7208
	parseMessage7208(finalData)
}

func parseMessage7208(data []byte) {
	if len(data) < 256 {
		return
	}

	// Message 7208 structure: BCAST_HEADER(40) + NoOfRecords(2) + Records
	// After 8-byte skip, BCAST_HEADER is at offset 0-39
	// NoOfRecords is at offset 40-41
	// Records start at offset 42 (same as message 17202 which WORKS)
	recordStart := 42 // FIXED: Records start at offset 42 (not 50)

	// DEBUG: Show first token for comparison with message 7202
	if atomic.LoadInt64(&parsedCount) == 0 {
		fmt.Printf("\n🔍 DEBUG - First Message 7208 Packet:\n")
		fmt.Printf("  Transaction Code at [10:12]: %d\n", binary.BigEndian.Uint16(data[10:12]))
		fmt.Printf("  First Token: %02X %02X %02X %02X = %d\n",
			data[recordStart], data[recordStart+1], data[recordStart+2], data[recordStart+3],
			binary.BigEndian.Uint32(data[recordStart:recordStart+4]))
		fmt.Printf("  BookType: %d\n", binary.BigEndian.Uint16(data[recordStart+4:recordStart+6]))
		fmt.Printf("  LastTradedPrice: %d (%.2f)\n",
			binary.BigEndian.Uint32(data[recordStart+12:recordStart+16]),
			float64(binary.BigEndian.Uint32(data[recordStart+12:recordStart+16]))/100.0)
	}

	msg := &Message7208{
		Token:                          binary.BigEndian.Uint32(data[recordStart+0 : recordStart+4]),
		BookType:                       binary.BigEndian.Uint16(data[recordStart+4 : recordStart+6]),
		TradingStatus:                  binary.BigEndian.Uint16(data[recordStart+6 : recordStart+8]),
		VolumeTradedToday:              binary.BigEndian.Uint32(data[recordStart+8 : recordStart+12]),
		LastTradedPrice:                binary.BigEndian.Uint32(data[recordStart+12 : recordStart+16]),
		NetChangeIndicator:             data[recordStart+16],
		VolTrdTodayExcdIndc:            data[recordStart+17],
		NetPriceChangeFromClosingPrice: binary.BigEndian.Uint32(data[recordStart+18 : recordStart+22]),
		LastTradeQuantity:              binary.BigEndian.Uint32(data[recordStart+22 : recordStart+26]),
		LastTradeTime:                  binary.BigEndian.Uint32(data[recordStart+26 : recordStart+30]),
		AverageTradePrice:              binary.BigEndian.Uint32(data[recordStart+30 : recordStart+34]),
		AuctionNumber:                  binary.BigEndian.Uint16(data[recordStart+34 : recordStart+36]),
		AuctionStatus:                  binary.BigEndian.Uint16(data[recordStart+36 : recordStart+38]),
		InitiatorType:                  binary.BigEndian.Uint16(data[recordStart+38 : recordStart+40]),
		InitiatorPrice:                 binary.BigEndian.Uint32(data[recordStart+40 : recordStart+44]),
		InitiatorQuantity:              binary.BigEndian.Uint32(data[recordStart+44 : recordStart+48]),
		AuctionPrice:                   binary.BigEndian.Uint32(data[recordStart+48 : recordStart+52]),
		AuctionQuantity:                binary.BigEndian.Uint32(data[recordStart+52 : recordStart+56]),
	}

	// Parse remaining fields
	if len(data) >= recordStart+214 {
		msg.BbTotalBuyFlag = binary.BigEndian.Uint16(data[recordStart+176 : recordStart+178])
		msg.BbTotalSellFlag = binary.BigEndian.Uint16(data[recordStart+178 : recordStart+180])

		if len(data) >= recordStart+196 {
			msg.TotalBuyQuantity = float64FromBytes(data[recordStart+180 : recordStart+188])
			msg.TotalSellQuantity = float64FromBytes(data[recordStart+188 : recordStart+196])
		}

		if len(data) >= recordStart+214 {
			msg.ClosingPrice = binary.BigEndian.Uint32(data[recordStart+198 : recordStart+202])
			msg.OpenPrice = binary.BigEndian.Uint32(data[recordStart+202 : recordStart+206])
			msg.HighPrice = binary.BigEndian.Uint32(data[recordStart+206 : recordStart+210])
			msg.LowPrice = binary.BigEndian.Uint32(data[recordStart+210 : recordStart+214])
		}
	}

	// Parse MBP information (bid/ask data)
	if len(data) >= recordStart+175 {
		bestBid, bestAsk, bidLevels, askLevels := ParseMBPInformation(data, recordStart)
		msg.BestBidPrice = bestBid
		msg.BestAskPrice = bestAsk
		msg.BidAskSpread = bestAsk - bestBid
		msg.BidLevels = len(bidLevels)
		msg.AskLevels = len(askLevels)
	}

	// Export to CSV
	exportToCSV(msg)
	atomic.AddInt64(&parsedCount, 1)
}

func ParseMBPInformation(data []byte, recordStart int) (bestBid, bestAsk float64, bidLevels, askLevels []MBP_INFORMATION) {
	if len(data) < recordStart+176 {
		return 0, 0, nil, nil
	}

	mbpStart := recordStart + 56

	for i := 0; i < 10; i++ {
		offset := mbpStart + (i * 12)
		if offset+12 > len(data) {
			break
		}

		mbp := MBP_INFORMATION{
			Quantity:       binary.BigEndian.Uint32(data[offset : offset+4]),
			Price:          binary.BigEndian.Uint32(data[offset+4 : offset+8]),
			NumberOfOrders: binary.BigEndian.Uint16(data[offset+8 : offset+10]),
			BbBuySellFlag:  binary.BigEndian.Uint16(data[offset+10 : offset+12]),
		}

		if mbp.Price == 0 || mbp.Quantity == 0 {
			continue
		}

		price := float64(mbp.Price) / 100.0

		// Determine if bid or ask
		if mbp.BbBuySellFlag == 1 || mbp.BbBuySellFlag == 66 || (mbp.BbBuySellFlag == 0 && i < 5) {
			bidLevels = append(bidLevels, mbp)
			if bestBid == 0 || price > bestBid {
				bestBid = price
			}
		} else {
			askLevels = append(askLevels, mbp)
			if bestAsk == 0 || price < bestAsk {
				bestAsk = price
			}
		}
	}

	return bestBid, bestAsk, bidLevels, askLevels
}

func exportToCSV(msg *Message7208) {
	csvMutex.Lock()
	defer csvMutex.Unlock()

	record := []string{
		time.Now().Format("2006-01-02 15:04:05.000"),
		fmt.Sprintf("%d", msg.Token),
		fmt.Sprintf("%d", msg.BookType),
		fmt.Sprintf("%d", msg.TradingStatus),
		fmt.Sprintf("%d", msg.VolumeTradedToday),
		fmt.Sprintf("%.2f", float64(msg.LastTradedPrice)/100.0),
		fmt.Sprintf("%c", msg.NetChangeIndicator),
		fmt.Sprintf("%.2f", float64(msg.NetPriceChangeFromClosingPrice)/100.0),
		fmt.Sprintf("%d", msg.LastTradeQuantity),
		fmt.Sprintf("%d", msg.LastTradeTime),
		fmt.Sprintf("%.2f", float64(msg.AverageTradePrice)/100.0),
		fmt.Sprintf("%.2f", msg.BestBidPrice),
		fmt.Sprintf("%.2f", msg.BestAskPrice),
		fmt.Sprintf("%.2f", msg.BidAskSpread),
		fmt.Sprintf("%d", msg.BidLevels),
		fmt.Sprintf("%d", msg.AskLevels),
		fmt.Sprintf("%.0f", msg.TotalBuyQuantity),
		fmt.Sprintf("%.0f", msg.TotalSellQuantity),
		fmt.Sprintf("%.2f", float64(msg.OpenPrice)/100.0),
		fmt.Sprintf("%.2f", float64(msg.HighPrice)/100.0),
		fmt.Sprintf("%.2f", float64(msg.LowPrice)/100.0),
		fmt.Sprintf("%.2f", float64(msg.ClosingPrice)/100.0),
	}

	csvWriter.Write(record)
	csvWriter.Flush()
}

func float64FromBytes(b []byte) float64 {
	bits := binary.BigEndian.Uint64(b)
	return math.Float64frombits(bits)
}
