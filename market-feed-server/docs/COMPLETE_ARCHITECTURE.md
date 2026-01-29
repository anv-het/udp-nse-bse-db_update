# Market Feed Server - Complete Architecture Documentation

## Overview

The Market Feed Server is a centralized Go application that manages multiple stock market UDP feed servers for both NSE (National Stock Exchange) and BSE (Bombay Stock Exchange) segments. It receives real-time market data via multicast UDP, decodes the packets, and stores Token→LTP (Last Traded Price) mappings in both CSV files and SQL Server database.

## System Architecture

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                         MARKET FEED SERVER                                    │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │                        main.go (Orchestrator)                        │    │
│  │  - Loads configuration from .env                                     │    │
│  │  - Loads NSE Index master for token mapping                          │    │
│  │  - Initializes database connection                                   │    │
│  │  - Starts segment handlers for enabled segments                      │    │
│  │  - Manages graceful shutdown                                         │    │
│  │  - Periodic status reporting                                         │    │
│  │  - Per-segment DB sync with configurable intervals                   │    │
│  │  - Market hours enforcement                                          │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                                    │                                         │
│  ┌─────────────────────────────────┼─────────────────────────────────┐      │
│  │                                 │                                 │      │
│  ▼                                 ▼                                 ▼      │
│ NSE_CM   NSE_FO   NSE_INDEX   BSE_CM   BSE_FO   BSE_INDEX             │      │
│   │         │         │         │         │         │                       │
│   └─────────┴─────────┴─────────┴─────────┴─────────┘                       │
│                        │                                                     │
│                        ▼                                                     │
│  ┌───────────────────────────────────────────────────────────────────┐     │
│  │                         Decoder Package                            │     │
│  │  ┌──────────────────────┐    ┌──────────────────────────┐        │     │
│  │  │   NSE Decoder        │    │     BSE Decoder          │        │     │
│  │  │   - LZO Decompression│    │     - No Compression     │        │     │
│  │  │   - Big-Endian       │    │     - Little-Endian      │        │     │
│  │  │   - Msg 7207 (Index) │    │     - Msg 2011/2012 (Idx)│        │     │
│  │  │   - Msg 7208 (CM/FO) │    │     - Msg 2020/2021      │        │     │
│  │  └──────────────────────┘    └──────────────────────────┘        │     │
│  └───────────────────────────────────────────────────────────────────┘     │
│                                    │                                         │
│                        ┌───────────┴───────────┐                            │
│                        ▼                       ▼                            │
│  ┌─────────────────────────┐    ┌─────────────────────────────┐            │
│  │   CSV Export            │    │   SQL Server Database        │            │
│  │   (Per Segment/Day)     │    │   TRUNCATE + INSERT Pattern  │            │
│  └─────────────────────────┘    └─────────────────────────────┘            │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

## Supported Segments

| Segment    | Exchange | Multicast IP    | Port   | Message Type | Encoding    | Compression |
|------------|----------|-----------------|--------|--------------|-------------|-------------|
| NSE_CM     | NSE      | 233.1.2.5       | 8222   | 7208         | Big-Endian  | LZO         |
| NSE_FO     | NSE      | 233.1.2.5       | 34330  | 7208         | Big-Endian  | LZO         |
| NSE_INDEX  | NSE      | 233.1.2.6       | 8224   | 7207         | Big-Endian  | LZO         |
| BSE_CM     | BSE      | 239.1.2.5       | 26001  | 2020         | Little-End  | None        |
| BSE_FO     | BSE      | 239.1.2.5       | 26002  | 2021         | Little-End  | None        |
| BSE_INDEX  | BSE      | 239.1.2.5       | 26001  | 2011/2012    | Little-End  | None        |

## Database Schema

All tables have the same unified schema:

```sql
CREATE TABLE [dbo].[LIVE_UDP_XXX] (
    [Token] INT NOT NULL,
    [LTP] DECIMAL(18, 2) NOT NULL,
    [UpdatedAt] DATETIME2 NOT NULL DEFAULT GETDATE(),
    CONSTRAINT [PK_LIVE_UDP_XXX] PRIMARY KEY CLUSTERED ([Token] ASC)
)
```

### Table Names:
- `LIVE_UDP_NSE_CM`
- `LIVE_UDP_NSE_FO`
- `LIVE_UDP_NSE_INDEX`
- `LIVE_UDP_BSE_CM`
- `LIVE_UDP_BSE_FO`
- `LIVE_UDP_BSE_INDEX`

### Database Save Logic (CRITICAL):
Every DB save cycle MUST:
1. **TRUNCATE** the table (remove all existing data)
2. **INSERT** fresh snapshot data

No appending. No partial updates. This ensures data consistency.

## Project Structure

```
market-feed-server/
├── .env                    # Configuration file
├── go.mod                  # Go module definition
├── main.go                 # Main entry point (orchestrator)
├── config/
│   └── config.go           # Configuration management
├── models/
│   └── models.go           # Data structures (MarketData, TokenLTP, etc.)
├── decoder/
│   ├── decoder.go          # Packet decoding (NSE & BSE)
│   └── lzo.go              # LZO decompression for NSE
├── segment/
│   └── segment.go          # Segment handler (UDP listener, processor)
├── database/
│   └── database.go         # SQL Server operations (TRUNCATE + INSERT)
├── indexmap/
│   └── indexmap.go         # NSE Index name to token mapping
├── docs/
│   └── ARCHITECTURE.md     # This file
└── csv_output/             # CSV output directory (auto-created)
```

## Data Flow

```
1. UDP Multicast Packet Received
         │
         ▼
2. Check if Compressed (NSE uses LZO)
         │
    ┌────┴────┐
    │         │
    ▼         ▼
  LZO      Raw Data
Decompress
    │         │
    └────┬────┘
         │
         ▼
3. Parse Header (Big-Endian for NSE, Little-Endian for BSE)
         │
         ▼
4. Route based on Message Type:
   - NSE 7207 → Index Parser
   - NSE 7208 → CM/FO Parser  
   - BSE 2011/2012 → BSE Index Parser
   - BSE 2020/2021 → BSE CM/FO Parser
         │
         ▼
5. Extract Token + LTP
         │
         ▼
6. For NSE INDEX: Resolve Token from IndexName using mapping
         │
         ▼
7. Update In-Memory Token→LTP Map
         │
    ┌────┴────┐
    │         │
    ▼         ▼
8. CSV Export    DB Sync (periodic)
   (if enabled)  TRUNCATE → INSERT
```

## NSE Index Token Mapping

NSE INDEX messages (7207) contain index names but not tokens. The system uses a mapping file to resolve tokens:

**File**: `nse_cm_index_master.csv`
**Format**: `id,index_name,token,created_at`

Example:
```csv
3,Nifty 50,26000,2025-11-10
6,Nifty Bank,26009,2025-11-10
```

The mapper is loaded at startup and used to convert index names to tokens for database storage.

## Configuration Reference (.env)

```properties
# Market Timing
MARKET_START_TIME=09:15:00
MARKET_END_TIME=15:30:00

# Data Save
DATA_SAVE_DURATION_SECONDS=10
CSV_OUTPUT_DIR=csv_output
NSE_INDEX_MASTER_PATH=../nse_cm_index_master.csv

# Segment Configuration (example for NSE_CM)
SEGMENT_NSE_CM_ENABLED=true
SEGMENT_NSE_CM_MULTICAST_IP=233.1.2.5
SEGMENT_NSE_CM_PORT=8222
SEGMENT_NSE_CM_SAVE_CSV=true
SEGMENT_NSE_CM_SAVE_DB=true
SEGMENT_NSE_CM_SAVE_DB_DURATION=8

# Database
DB_HOST=192.168.102.120
DB_PORT=1433
DB_USERNAME=sa
DB_PASSWORD=******
DB_DATABASE=AP
DB_DRIVER=ODBC Driver 17 for SQL Server
```

## Segment Lifecycle

1. **Startup**:
   - Load configuration
   - Load NSE Index master (if NSE_INDEX enabled)
   - Connect to database
   - Ensure tables exist
   - Start enabled segments

2. **Running**:
   - Each segment:
     - Listens on multicast UDP
     - Decodes packets
     - Updates Token→LTP map
     - Exports to CSV (if enabled)
   - Per-segment DB sync runs on configurable intervals

3. **Market Hours**:
   - Operations only during market hours
   - Server waits for market to open if started early
   - Operations pause after market close

4. **Shutdown**:
   - Signal received (Ctrl+C)
   - Final DB sync
   - Close all segments
   - Close database connection

## Message Type Details

### NSE Message 7207 (BCAST_INDICES)
- Structure: BCAST_HEADER (40 bytes) + INDICES records (72 bytes each)
- Maximum 6 indices per packet
- Contains: IndexName, IndexValue, High, Low, Open, Close, etc.

### NSE Message 7208 (Market By Price)
- Structure: BCAST_HEADER (40 bytes) + Records
- CM Record: 262 bytes
- FO Record: 214 bytes
- Contains: Token, LTP, Volume, OHLC, Order Book

### BSE Message 2011/2012 (Index)
- Structure: Header (36 bytes) + Index Records (40 bytes each)
- 2011: Critical indices (1 second frequency)
- 2012: Other indices (8 second frequency)

### BSE Message 2020/2021 (CM/FO)
- Structure: Header (36 bytes) + Records (264 bytes each)
- All fields are Little-Endian

## Running the Server

```bash
# Build
go build -o market-feed-server.exe ./...

# Run
./market-feed-server.exe

# Or run directly
go run ./...
```

## Verification Checklist

| Feature | Status |
|---------|--------|
| NSE CM Decoding (7208) | ✅ Implemented |
| NSE FO Decoding (7208) | ✅ Implemented |
| NSE INDEX Decoding (7207) | ✅ Implemented |
| BSE CM Decoding (2020) | ✅ Implemented |
| BSE FO Decoding (2021) | ✅ Implemented |
| BSE INDEX Decoding (2011/2012) | ✅ Implemented |
| CSV Export | ✅ Implemented |
| DB TRUNCATE + INSERT | ✅ Implemented |
| Per-segment DB sync intervals | ✅ Implemented |
| Market hours enforcement | ✅ Implemented |
| NSE Index token mapping | ✅ Implemented |
| Graceful shutdown | ✅ Implemented |
| Day-wise file management | ✅ (timestamp in filename) |
