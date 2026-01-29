// Package models defines data structures for market feed
package models

import (
	"sync"
	"time"
)

// MarketData represents a single market data record
type MarketData struct {
	Token                          uint32
	BookType                       uint16
	TradingStatus                  uint16
	VolumeTradedToday              int64
	LastTradedPrice                uint32 // Price in paise (divide by 100 for rupees)
	NetChangeIndicator             byte
	NetPriceChangeFromClosingPrice uint32
	LastTradeQuantity              uint32
	LastTradeTime                  uint32
	AverageTradePrice              uint32
	AuctionNumber                  uint16
	AuctionStatus                  uint16
	InitiatorType                  uint16
	InitiatorPrice                 uint32
	InitiatorQuantity              uint32
	AuctionPrice                   uint32
	AuctionQuantity                uint32
	BbTotalBuyFlag                 uint16
	BbTotalSellFlag                uint16
	TotalBuyQuantity               int64
	TotalSellQuantity              int64
	ClosingPrice                   uint32
	OpenPrice                      uint32
	HighPrice                      uint32
	LowPrice                       uint32
	IndicativeClosePrice           uint32
	MBPData                        [10]MBPInfo
	Timestamp                      time.Time
	// Index-specific fields
	IndexName string  // Index name (for NSE/BSE INDEX segments)
	MarketCap float64 // Market capitalization (for index data)
}

// MBPInfo represents Market By Price information for a single level
type MBPInfo struct {
	Quantity       int64
	Price          uint32
	NumberOfOrders uint16
	BbBuySellFlag  uint16 // 0 = Buy, 1 = Sell
}

// TokenLTP represents the minimal Token to LTP mapping for database storage
type TokenLTP struct {
	Token uint32
	LTP   float64 // Price in rupees (already divided by 100)
}

// TokenLTPMap is a thread-safe map for storing Token -> LTP mappings
type TokenLTPMap struct {
	data map[uint32]float64
	mu   sync.RWMutex
}

// NewTokenLTPMap creates a new thread-safe Token -> LTP map
func NewTokenLTPMap() *TokenLTPMap {
	return &TokenLTPMap{
		data: make(map[uint32]float64),
	}
}

// Set sets the LTP for a given token
func (m *TokenLTPMap) Set(token uint32, ltp float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[token] = ltp
}

// Get gets the LTP for a given token
func (m *TokenLTPMap) Get(token uint32) (float64, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ltp, ok := m.data[token]
	return ltp, ok
}

// GetAll returns a copy of all Token -> LTP mappings
func (m *TokenLTPMap) GetAll() []TokenLTP {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make([]TokenLTP, 0, len(m.data))
	for token, ltp := range m.data {
		result = append(result, TokenLTP{
			Token: token,
			LTP:   ltp,
		})
	}
	return result
}

// GetAllMap returns a copy of the underlying map
func (m *TokenLTPMap) GetAllMap() map[uint32]float64 {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make(map[uint32]float64, len(m.data))
	for k, v := range m.data {
		result[k] = v
	}
	return result
}

// Count returns the number of tokens in the map
func (m *TokenLTPMap) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.data)
}

// Clear clears all data from the map
func (m *TokenLTPMap) Clear() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data = make(map[uint32]float64)
}

// SegmentStats holds statistics for a segment
type SegmentStats struct {
	PacketCount         int64
	MessageCount        int64
	RecordsSaved        int64
	CompressedCount     int64
	DecompressedCount   int64
	DecompressionErrors int64
	LastUpdateTime      time.Time
	mu                  sync.RWMutex
}

// NewSegmentStats creates a new SegmentStats instance
func NewSegmentStats() *SegmentStats {
	return &SegmentStats{
		LastUpdateTime: time.Now(),
	}
}

// IncrementPacketCount atomically increments packet count
func (s *SegmentStats) IncrementPacketCount() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.PacketCount++
	s.LastUpdateTime = time.Now()
}

// IncrementMessageCount atomically increments message count
func (s *SegmentStats) IncrementMessageCount() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.MessageCount++
}

// IncrementRecordsSaved atomically increments records saved count
func (s *SegmentStats) IncrementRecordsSaved() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.RecordsSaved++
}

// IncrementCompressedCount atomically increments compressed packet count
func (s *SegmentStats) IncrementCompressedCount() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.CompressedCount++
}

// IncrementDecompressedCount atomically increments decompressed packet count
func (s *SegmentStats) IncrementDecompressedCount() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.DecompressedCount++
}

// IncrementDecompressionErrors atomically increments decompression error count
func (s *SegmentStats) IncrementDecompressionErrors() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.DecompressionErrors++
}

// GetStats returns a copy of all statistics
func (s *SegmentStats) GetStats() (packets, messages, saved, compressed, decompressed, errors int64, lastUpdate time.Time) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.PacketCount, s.MessageCount, s.RecordsSaved, s.CompressedCount, s.DecompressedCount, s.DecompressionErrors, s.LastUpdateTime
}
