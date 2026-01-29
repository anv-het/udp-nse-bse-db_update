// Package decoder handles UDP packet decoding for market data
package decoder

import (
	"encoding/binary"
	"math"
	"strings"

	"market-feed-server/config"
	"market-feed-server/models"
)

// BSE packet structure constants (per BSE NFCAST specification)
const (
	BSEHeaderSize  = 36  // Header size in bytes
	BSERecordSize  = 264 // Each record is 264 bytes
	BSEMaxRecords  = 50  // Maximum records per packet
	BSEMsgTypeEQ   = 2020
	BSEMsgTypeFO   = 2021
	BSEMsgTypeIDX1 = 2011 // Index (Critical indices - 1 second frequency)
	BSEMsgTypeIDX2 = 2012 // Index (Other indices - 8 second frequency)

	// BSE Index record structure constants
	BSEIndexRecordSize = 40 // 40 bytes per index record
	BSEIndexOffsetCode = 0  // Index Code (uint32, Little-Endian)
	BSEIndexOffsetHigh = 4  // High Value (int32, scaled by 100)
	BSEIndexOffsetLow  = 8  // Low Value (int32, scaled by 100)
	BSEIndexOffsetOpen = 12 // Open Value (int32, scaled by 100)
	BSEIndexOffsetPrev = 16 // Previous Close (int32, scaled by 100)
	BSEIndexOffsetLTP  = 20 // LTP - Index Value (int32, scaled by 100)
	BSEIndexOffsetName = 24 // Index Name (12-byte string, space padded)

	// NSE Index message constants
	NSEMsgTypeIndex    = 7207 // BCAST_INDICES message
	NSEIndexRecordSize = 72   // 71 bytes per protocol + 1 padding byte
)

// Decoder handles packet decoding for a specific segment
type Decoder struct {
	segmentType config.SegmentType
}

// NewDecoder creates a new decoder for the given segment type
func NewDecoder(segmentType config.SegmentType) *Decoder {
	return &Decoder{
		segmentType: segmentType,
	}
}

// DecodePacket decodes a raw UDP packet and returns market data
func (d *Decoder) DecodePacket(data []byte) ([]models.MarketData, error) {
	if len(data) < 6 {
		return nil, nil
	}

	// Extract compressed data
	cPackData := data[4:]
	if len(cPackData) < 2 {
		return nil, nil
	}

	iCompLen := binary.BigEndian.Uint16(cPackData[0:2])

	var finalData []byte
	if iCompLen > 0 {
		// Compressed packet
		offset := 2
		if offset+int(iCompLen) > len(cPackData) {
			return nil, nil
		}

		compressedPacket := cPackData[offset : offset+int(iCompLen)]
		decompressedData := make([]byte, 10240)
		decompLen, err := DecompressUltra(compressedPacket, decompressedData)
		if err != nil {
			return nil, err
		}
		finalData = decompressedData[:decompLen]
	} else {
		finalData = cPackData[2:]
	}

	if len(finalData) < 28 {
		return nil, nil
	}

	// Skip first 8 bytes - BCAST_HEADER starts at byte 8
	finalData = finalData[8:]

	if len(finalData) < 48 {
		return nil, nil
	}

	// Read transaction code (message type)
	messageCode := binary.BigEndian.Uint16(finalData[10:12])

	// Process based on message code and segment type
	switch d.segmentType {
	case config.SegmentNSEINDEX:
		// For NSE INDEX, we need message 7207 (BCAST_INDICES)
		if messageCode == NSEMsgTypeIndex {
			return d.parseNSEIndexMessage7207(finalData)
		}
		return nil, nil
	case config.SegmentNSECM, config.SegmentNSEFO:
		// For NSE CM/FO, we need message 7208 (Market By Price)
		if messageCode != 7208 {
			return nil, nil
		}
	default:
		// For other segments (BSE), handled separately
		return nil, nil
	}

	// Parse based on segment type
	switch d.segmentType.GetExchange() {
	case "NSE":
		if d.segmentType.GetSegmentName() == "FO" {
			return d.parseNSEFOMessage7208(finalData)
		}
		return d.parseNSECMMessage7208(finalData)
	case "BSE":
		// BSE parsing - similar structure, adjust as needed
		return d.parseBSEMessage(finalData)
	}

	return nil, nil
}

// parseNSECMMessage7208 parses NSE CM Message 7208
func (d *Decoder) parseNSECMMessage7208(data []byte) ([]models.MarketData, error) {
	if len(data) < 42 {
		return nil, nil
	}

	// Read number of records
	noOfRecords := binary.BigEndian.Uint16(data[40:42])
	if noOfRecords == 0 {
		return nil, nil
	}

	// Process each record (262 bytes per record for CM)
	offset := 42
	recordSize := 262
	results := make([]models.MarketData, 0, noOfRecords)

	for i := 0; i < int(noOfRecords) && i < 2; i++ {
		if offset+recordSize > len(data) {
			break
		}

		msg := models.MarketData{}

		// Parse INTERACTIVE ONLY MBP DATA structure
		msg.Token = binary.BigEndian.Uint32(data[offset : offset+4])
		msg.BookType = binary.BigEndian.Uint16(data[offset+4 : offset+6])
		msg.TradingStatus = binary.BigEndian.Uint16(data[offset+6 : offset+8])
		msg.VolumeTradedToday = int64(binary.BigEndian.Uint64(data[offset+8 : offset+16]))
		msg.LastTradedPrice = binary.BigEndian.Uint32(data[offset+16 : offset+20])
		msg.NetChangeIndicator = data[offset+20]
		msg.NetPriceChangeFromClosingPrice = binary.BigEndian.Uint32(data[offset+22 : offset+26])
		msg.LastTradeQuantity = binary.BigEndian.Uint32(data[offset+26 : offset+30])
		msg.LastTradeTime = binary.BigEndian.Uint32(data[offset+30 : offset+34])
		msg.AverageTradePrice = binary.BigEndian.Uint32(data[offset+34 : offset+38])
		msg.AuctionNumber = binary.BigEndian.Uint16(data[offset+38 : offset+40])
		msg.AuctionStatus = binary.BigEndian.Uint16(data[offset+40 : offset+42])
		msg.InitiatorType = binary.BigEndian.Uint16(data[offset+42 : offset+44])
		msg.InitiatorPrice = binary.BigEndian.Uint32(data[offset+44 : offset+48])
		msg.InitiatorQuantity = binary.BigEndian.Uint32(data[offset+48 : offset+52])
		msg.AuctionPrice = binary.BigEndian.Uint32(data[offset+52 : offset+56])
		msg.AuctionQuantity = binary.BigEndian.Uint32(data[offset+56 : offset+60])

		// Parse MBP INFORMATION (10 levels × 16 bytes = 160 bytes)
		mbpOffset := offset + 60
		for j := 0; j < 10; j++ {
			mbpStart := mbpOffset + (j * 16)
			if mbpStart+16 <= offset+recordSize {
				msg.MBPData[j].Quantity = int64(binary.BigEndian.Uint64(data[mbpStart : mbpStart+8]))
				msg.MBPData[j].Price = binary.BigEndian.Uint32(data[mbpStart+8 : mbpStart+12])
				msg.MBPData[j].NumberOfOrders = binary.BigEndian.Uint16(data[mbpStart+12 : mbpStart+14])
				msg.MBPData[j].BbBuySellFlag = binary.BigEndian.Uint16(data[mbpStart+14 : mbpStart+16])
			}
		}

		msg.BbTotalBuyFlag = binary.BigEndian.Uint16(data[offset+220 : offset+222])
		msg.BbTotalSellFlag = binary.BigEndian.Uint16(data[offset+222 : offset+224])
		msg.TotalBuyQuantity = int64(binary.BigEndian.Uint64(data[offset+224 : offset+232]))
		msg.TotalSellQuantity = int64(binary.BigEndian.Uint64(data[offset+232 : offset+240]))
		msg.ClosingPrice = binary.BigEndian.Uint32(data[offset+242 : offset+246])
		msg.OpenPrice = binary.BigEndian.Uint32(data[offset+246 : offset+250])
		msg.HighPrice = binary.BigEndian.Uint32(data[offset+250 : offset+254])
		msg.LowPrice = binary.BigEndian.Uint32(data[offset+254 : offset+258])
		msg.IndicativeClosePrice = binary.BigEndian.Uint32(data[offset+258 : offset+262])

		results = append(results, msg)
		offset += recordSize
	}

	return results, nil
}

// parseNSEFOMessage7208 parses NSE FO Message 7208
func (d *Decoder) parseNSEFOMessage7208(data []byte) ([]models.MarketData, error) {
	if len(data) < 256 {
		return nil, nil
	}

	// For FO, records start at offset 42
	recordStart := 42
	recordSize := 214

	if len(data) < recordStart+recordSize {
		return nil, nil
	}

	msg := models.MarketData{}

	msg.Token = binary.BigEndian.Uint32(data[recordStart+0 : recordStart+4])
	msg.BookType = binary.BigEndian.Uint16(data[recordStart+4 : recordStart+6])
	msg.TradingStatus = binary.BigEndian.Uint16(data[recordStart+6 : recordStart+8])
	msg.VolumeTradedToday = int64(binary.BigEndian.Uint32(data[recordStart+8 : recordStart+12]))
	msg.LastTradedPrice = binary.BigEndian.Uint32(data[recordStart+12 : recordStart+16])
	msg.NetChangeIndicator = data[recordStart+16]
	msg.NetPriceChangeFromClosingPrice = binary.BigEndian.Uint32(data[recordStart+18 : recordStart+22])
	msg.LastTradeQuantity = binary.BigEndian.Uint32(data[recordStart+22 : recordStart+26])
	msg.LastTradeTime = binary.BigEndian.Uint32(data[recordStart+26 : recordStart+30])
	msg.AverageTradePrice = binary.BigEndian.Uint32(data[recordStart+30 : recordStart+34])
	msg.AuctionNumber = binary.BigEndian.Uint16(data[recordStart+34 : recordStart+36])
	msg.AuctionStatus = binary.BigEndian.Uint16(data[recordStart+36 : recordStart+38])
	msg.InitiatorType = binary.BigEndian.Uint16(data[recordStart+38 : recordStart+40])
	msg.InitiatorPrice = binary.BigEndian.Uint32(data[recordStart+40 : recordStart+44])
	msg.InitiatorQuantity = binary.BigEndian.Uint32(data[recordStart+44 : recordStart+48])
	msg.AuctionPrice = binary.BigEndian.Uint32(data[recordStart+48 : recordStart+52])
	msg.AuctionQuantity = binary.BigEndian.Uint32(data[recordStart+52 : recordStart+56])

	// Parse remaining fields
	if len(data) >= recordStart+196 {
		msg.BbTotalBuyFlag = binary.BigEndian.Uint16(data[recordStart+176 : recordStart+178])
		msg.BbTotalSellFlag = binary.BigEndian.Uint16(data[recordStart+178 : recordStart+180])
		msg.TotalBuyQuantity = int64(binary.BigEndian.Uint64(data[recordStart+180 : recordStart+188]))
		msg.TotalSellQuantity = int64(binary.BigEndian.Uint64(data[recordStart+188 : recordStart+196]))
	}

	if len(data) >= recordStart+214 {
		msg.ClosingPrice = binary.BigEndian.Uint32(data[recordStart+198 : recordStart+202])
		msg.OpenPrice = binary.BigEndian.Uint32(data[recordStart+202 : recordStart+206])
		msg.HighPrice = binary.BigEndian.Uint32(data[recordStart+206 : recordStart+210])
		msg.LowPrice = binary.BigEndian.Uint32(data[recordStart+210 : recordStart+214])
	}

	return []models.MarketData{msg}, nil
}

// parseBSEMessage parses BSE market data messages (Message Types 2020/2021)
// BSE packet format: 36-byte header + N×264-byte records
// ALL fields are LITTLE-ENDIAN per BSE NFCAST specification
func (d *Decoder) parseBSEMessage(data []byte) ([]models.MarketData, error) {
	// BSE packets come raw (no compression, no 8-byte skip)
	// We receive the raw packet directly
	return nil, nil
}

// DecodeBSEPacket decodes a raw BSE UDP packet
// BSE packets are NOT compressed and have different structure than NSE
func (d *Decoder) DecodeBSEPacket(packet []byte, length int) ([]models.MarketData, error) {
	if length < BSEHeaderSize {
		return nil, nil
	}

	// Parse BSE header - Message type at offset 8-10 (Little-Endian)
	messageType := binary.LittleEndian.Uint16(packet[8:10])

	// Only process 2020 (EQ) or 2021 (FO)
	if messageType != 2020 && messageType != 2021 {
		return nil, nil
	}

	// Calculate number of records
	dataLen := length - BSEHeaderSize
	numRecords := dataLen / BSERecordSize
	if numRecords > BSEMaxRecords {
		numRecords = BSEMaxRecords
	}

	if numRecords == 0 {
		return nil, nil
	}

	results := make([]models.MarketData, 0, numRecords)

	// Parse each record
	offset := BSEHeaderSize
	for i := 0; i < numRecords; i++ {
		if offset+BSERecordSize > length {
			break
		}

		recordData := packet[offset : offset+BSERecordSize]

		// Token: Little-Endian uint32 at offset 0
		token := binary.LittleEndian.Uint32(recordData[0:4])

		// Skip empty records (token 0 or 1 indicates NULL slot)
		if token <= 1 {
			offset += BSERecordSize
			continue
		}

		msg := models.MarketData{
			Token: token,
		}

		// LTP: Little-Endian int32 at offset 36 (paise)
		ltp := int32(binary.LittleEndian.Uint32(recordData[36:40]))
		msg.LastTradedPrice = uint32(ltp) // Store as paise

		// Open: Little-Endian int32 at offset 4 (paise)
		openPrice := int32(binary.LittleEndian.Uint32(recordData[4:8]))
		msg.OpenPrice = uint32(openPrice)

		// High: Little-Endian int32 at offset 12 (paise)
		highPrice := int32(binary.LittleEndian.Uint32(recordData[12:16]))
		msg.HighPrice = uint32(highPrice)

		// Low: Little-Endian int32 at offset 16 (paise)
		lowPrice := int32(binary.LittleEndian.Uint32(recordData[16:20]))
		msg.LowPrice = uint32(lowPrice)

		// Previous Close: Little-Endian int32 at offset 8 (paise)
		prevClose := int32(binary.LittleEndian.Uint32(recordData[8:12]))
		msg.ClosingPrice = uint32(prevClose)

		// Volume: Little-Endian int32 at offset 24
		volume := int32(binary.LittleEndian.Uint32(recordData[24:28]))
		msg.VolumeTradedToday = int64(volume)

		// ATP: Little-Endian int32 at offset 84 (paise)
		atp := int32(binary.LittleEndian.Uint32(recordData[84:88]))
		msg.AverageTradePrice = uint32(atp)

		// Parse order book (5 levels at offset 104)
		d.parseBSEOrderBook(recordData, &msg)

		results = append(results, msg)
		offset += BSERecordSize
	}

	return results, nil
}

// parseBSEOrderBook parses the 5-level order book from BSE record
// Structure: Each level = 32 bytes (16-byte Bid + 16-byte Ask)
// Each block: Price(4B) + Qty(4B) + Flag(4B) + Reserved(4B) = 16 bytes
func (d *Decoder) parseBSEOrderBook(data []byte, msg *models.MarketData) {
	const orderBookOffset = 104

	for level := 0; level < 5; level++ {
		// Calculate offsets for this level
		bidOffset := orderBookOffset + (level * 32)
		askOffset := bidOffset + 16

		// Ensure we have enough data
		if askOffset+16 > len(data) {
			break
		}

		// Bid: Price (offset+0) and Quantity (offset+4) - Little-Endian
		bidPrice := binary.LittleEndian.Uint32(data[bidOffset : bidOffset+4])
		bidQty := int32(binary.LittleEndian.Uint32(data[bidOffset+4 : bidOffset+8]))

		// Ask: Price (offset+0) and Quantity (offset+4) - Little-Endian
		askPrice := binary.LittleEndian.Uint32(data[askOffset : askOffset+4])
		askQty := int32(binary.LittleEndian.Uint32(data[askOffset+4 : askOffset+8]))

		// Store in MBPData array (bid levels 0-4, ask levels 5-9)
		msg.MBPData[level].Price = bidPrice
		msg.MBPData[level].Quantity = int64(bidQty)
		msg.MBPData[level].BbBuySellFlag = 0 // Buy

		msg.MBPData[level+5].Price = askPrice
		msg.MBPData[level+5].Quantity = int64(askQty)
		msg.MBPData[level+5].BbBuySellFlag = 1 // Sell
	}
}

// IsBSEPacket checks if this is a BSE packet (by checking message type)
func IsBSEPacket(packet []byte) bool {
	if len(packet) < 10 {
		return false
	}
	msgType := binary.LittleEndian.Uint16(packet[8:10])
	return msgType == 2020 || msgType == 2021 || msgType == 2011 || msgType == 2012
}

// GetBSEMessageType returns the BSE message type from packet
func GetBSEMessageType(packet []byte) uint16 {
	if len(packet) < 10 {
		return 0
	}
	return binary.LittleEndian.Uint16(packet[8:10])
}

// GetMessageCode extracts the message code from packet data
func (d *Decoder) GetMessageCode(data []byte) uint16 {
	if len(data) < 6 {
		return 0
	}

	cPackData := data[4:]
	if len(cPackData) < 2 {
		return 0
	}

	iCompLen := binary.BigEndian.Uint16(cPackData[0:2])

	var finalData []byte
	if iCompLen > 0 {
		offset := 2
		if offset+int(iCompLen) > len(cPackData) {
			return 0
		}

		compressedPacket := cPackData[offset : offset+int(iCompLen)]
		decompressedData := make([]byte, 10240)
		decompLen, err := DecompressUltra(compressedPacket, decompressedData)
		if err != nil {
			return 0
		}
		finalData = decompressedData[:decompLen]
	} else {
		finalData = cPackData[2:]
	}

	if len(finalData) < 28 {
		return 0
	}

	finalData = finalData[8:]

	if len(finalData) < 12 {
		return 0
	}

	return binary.BigEndian.Uint16(finalData[10:12])
}

// IsCompressed checks if a packet is compressed
func IsCompressed(data []byte) bool {
	if len(data) < 6 {
		return false
	}
	cPackData := data[4:]
	if len(cPackData) < 2 {
		return false
	}
	iCompLen := binary.BigEndian.Uint16(cPackData[0:2])
	return iCompLen > 0
}

// =============================================================================
// NSE INDEX MESSAGE 7207 (BCAST_INDICES) PARSER
// =============================================================================

// parseNSEIndexMessage7207 parses NSE INDEX Message 7207 (Broadcast Indices)
// Protocol: BCAST_HEADER (40 bytes) + INDICES records (72 bytes each, max 6)
func (d *Decoder) parseNSEIndexMessage7207(data []byte) ([]models.MarketData, error) {
	if len(data) < 42 { // 40-byte header + at least 2 bytes for NoOfRecords
		return nil, nil
	}

	// NoOfRecords is right after the 40-byte BCAST_HEADER
	noOfRecords := binary.BigEndian.Uint16(data[40:42])
	if noOfRecords == 0 || noOfRecords > 6 {
		return nil, nil
	}

	results := make([]models.MarketData, 0, noOfRecords)
	offset := 42

	for i := 0; i < int(noOfRecords) && i < 6; i++ {
		if offset+NSEIndexRecordSize > len(data) {
			break
		}

		// Parse Index record per NSE Protocol Table 43.1
		// Layout with +1 byte filler after IndexName:
		//   IndexName:      21 bytes (offset+0 to offset+20)
		//   Filler:          1 byte  (offset+21)
		//   IndexValue:      4 bytes (offset+22 to offset+25) - Big Endian
		//   etc.

		// Extract IndexName (21 bytes)
		indexNameBytes := data[offset : offset+21]
		indexName := strings.TrimRight(string(indexNameBytes), "\x00 ")

		// IndexValue (LTP): int32 Big-Endian at offset+22 (scaled by 100)
		indexValue := int32(binary.BigEndian.Uint32(data[offset+22 : offset+26]))
		ltp := float64(indexValue) / 100.0

		// High: int32 Big-Endian at offset+26
		highValue := int32(binary.BigEndian.Uint32(data[offset+26 : offset+30]))

		// Low: int32 Big-Endian at offset+30
		lowValue := int32(binary.BigEndian.Uint32(data[offset+30 : offset+34]))

		// Open: int32 Big-Endian at offset+34
		openValue := int32(binary.BigEndian.Uint32(data[offset+34 : offset+38]))

		// Close: int32 Big-Endian at offset+38
		closeValue := int32(binary.BigEndian.Uint32(data[offset+38 : offset+42]))

		// MarketCapitalisation: 8-byte DOUBLE at offset+63 (Big-Endian IEEE 754)
		marketCapBits := binary.BigEndian.Uint64(data[offset+63 : offset+71])
		marketCap := math.Float64frombits(marketCapBits)

		msg := models.MarketData{
			Token:           0, // Will be resolved using index name mapping
			IndexName:       indexName,
			LastTradedPrice: uint32(indexValue), // Store raw value (paise)
			HighPrice:       uint32(highValue),
			LowPrice:        uint32(lowValue),
			OpenPrice:       uint32(openValue),
			ClosingPrice:    uint32(closeValue),
			MarketCap:       marketCap,
		}

		// LTP already converted to rupees for direct storage
		_ = ltp

		results = append(results, msg)
		offset += NSEIndexRecordSize
	}

	return results, nil
}

// =============================================================================
// BSE INDEX MESSAGE 2011/2012 PARSER
// =============================================================================

// DecodeBSEIndexPacket decodes BSE Index packets (Message Types 2011/2012)
// BSE Index packets are NOT compressed, 40 bytes per record
func (d *Decoder) DecodeBSEIndexPacket(packet []byte, length int) ([]models.MarketData, error) {
	if length < BSEHeaderSize {
		return nil, nil
	}

	// Parse BSE header - Message type at offset 8-10 (Little-Endian)
	messageType := binary.LittleEndian.Uint16(packet[8:10])

	// Only process 2011 or 2012 (Index messages)
	if messageType != BSEMsgTypeIDX1 && messageType != BSEMsgTypeIDX2 {
		return nil, nil
	}

	// Calculate number of records
	dataLen := length - BSEHeaderSize
	numRecords := dataLen / BSEIndexRecordSize
	if numRecords == 0 {
		return nil, nil
	}

	results := make([]models.MarketData, 0, numRecords)
	offset := BSEHeaderSize

	for i := 0; i < numRecords; i++ {
		if offset+BSEIndexRecordSize > length {
			break
		}

		recordData := packet[offset : offset+BSEIndexRecordSize]

		// Index Code: uint32 Little-Endian at offset 0
		indexCode := binary.LittleEndian.Uint32(recordData[BSEIndexOffsetCode : BSEIndexOffsetCode+4])

		// Skip empty records
		if indexCode == 0 {
			offset += BSEIndexRecordSize
			continue
		}

		// LTP (Index Value): int32 Little-Endian at offset 20 (scaled by 100)
		ltp := int32(binary.LittleEndian.Uint32(recordData[BSEIndexOffsetLTP : BSEIndexOffsetLTP+4]))

		// High: int32 Little-Endian at offset 4
		highValue := int32(binary.LittleEndian.Uint32(recordData[BSEIndexOffsetHigh : BSEIndexOffsetHigh+4]))

		// Low: int32 Little-Endian at offset 8
		lowValue := int32(binary.LittleEndian.Uint32(recordData[BSEIndexOffsetLow : BSEIndexOffsetLow+4]))

		// Open: int32 Little-Endian at offset 12
		openValue := int32(binary.LittleEndian.Uint32(recordData[BSEIndexOffsetOpen : BSEIndexOffsetOpen+4]))

		// Previous Close: int32 Little-Endian at offset 16
		prevClose := int32(binary.LittleEndian.Uint32(recordData[BSEIndexOffsetPrev : BSEIndexOffsetPrev+4]))

		// Index Name: 12-byte string at offset 24
		nameBytes := recordData[BSEIndexOffsetName : BSEIndexOffsetName+12]
		indexName := strings.TrimRight(string(nameBytes), "\x00 ")

		msg := models.MarketData{
			Token:           indexCode,
			IndexName:       indexName,
			LastTradedPrice: uint32(ltp),
			HighPrice:       uint32(highValue),
			LowPrice:        uint32(lowValue),
			OpenPrice:       uint32(openValue),
			ClosingPrice:    uint32(prevClose),
		}

		results = append(results, msg)
		offset += BSEIndexRecordSize
	}

	return results, nil
}
