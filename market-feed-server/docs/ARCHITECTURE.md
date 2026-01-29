# Market Feed Server - Architecture Documentation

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
│  │  - Initializes database connection                                   │    │
│  │  - Starts segment handlers for enabled segments                      │    │
│  │  - Manages graceful shutdown                                         │    │
│  │  - Periodic status reporting                                         │    │
│  │  - DB sync every 5 seconds                                           │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                                    │                                         │
│      ┌─────────────────────────────┼─────────────────────────────┐          │
│      │                             │                             │          │
│      ▼                             ▼                             ▼          │
│  ┌────────────┐              ┌────────────┐              ┌────────────┐     │
│  │  NSE CM    │              │  NSE FO    │              │  BSE CM    │     │
│  │  Segment   │              │  Segment   │              │  Segment   │     │
│  │  Handler   │              │  Handler   │              │  Handler   │     │
│  └─────┬──────┘              └─────┬──────┘              └─────┬──────┘     │
│        │                           │                           │            │
│        ▼                           ▼                           ▼            │
│  ┌───────────────────────────────────────────────────────────────────┐     │
│  │                         Decoder Package                            │     │
│  │  ┌──────────────────────┐    ┌──────────────────────────┐        │     │
│  │  │   NSE Decoder        │    │     BSE Decoder          │        │     │
│  │  │   - LZO Decompression│    │     - No Compression     │        │     │
│  │  │   - Big-Endian       │    │     - Little-Endian      │        │     │
│  │  │   - Msg Type 7208    │    │     - Msg Types 2020/21  │        │     │
│  │  └──────────────────────┘    └──────────────────────────┘        │     │
│  └───────────────────────────────────────────────────────────────────┘     │
│                                    │                                         │
│                                    ▼                                         │
│  ┌───────────────────────────────────────────────────────────────────┐     │
│  │                      Data Storage Layer                            │     │
│  │  ┌────────────────────┐    ┌────────────────────────────┐        │     │
│  │  │   CSV Export       │    │   SQL Server Database      │        │     │
│  │  │   (Per Segment)    │    │   (Token, LTP, UpdatedAt)  │        │     │
│  │  └────────────────────┘    └────────────────────────────┘        │     │
│  └───────────────────────────────────────────────────────────────────┘     │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

## Supported Segments

| Segment    | Exchange | Multicast IP    | Port   | Message Type | Encoding    | Compression |
|------------|----------|-----------------|--------|--------------|-------------|-------------|
| NSE_CM     | NSE      | 233.1.2.5       | 8222   | 7208         | Big-Endian  | LZO         |
| NSE_FO     | NSE      | 231.31.31.4     | 34330  | 7208         | Big-Endian  | LZO         |
| NSE_INDEX  | NSE      | (configurable)  | (cfg)  | 7208         | Big-Endian  | LZO         |
| BSE_CM     | BSE      | 239.1.2.5       | 26001  | 2020         | Little-End  | None        |
| BSE_FO     | BSE      | 239.1.2.5       | 26002  | 2021         | Little-End  | None        |
| BSE_INDEX  | BSE      | (configurable)  | (cfg)  | 2011/2012    | Little-End  | None        |

## Project Structure

```
market-feed-server/
├── .env                    # Configuration file
├── go.mod                  # Go module definition
├── main.go                 # Main entry point
├── config/
│   └── config.go           # Configuration management
├── models/
│   └── models.go           # Data structures
├── decoder/
│   ├── decoder.go          # Packet decoding (NSE & BSE)
│   └── lzo.go              # LZO decompression for NSE
├── segment/
│   └── segment.go          # Segment handler
├── database/
│   └── database.go         # SQL Server operations
├── docs/
│   └── ARCHITECTURE.md     # This file
└── csv_output/             # CSV output directory
```

## Key Components

### 1. Configuration (config/config.go)

Loads settings from `.env` file:
- Database connection parameters (Server, Port, Database, User, Password)
- Market timing (Start/End times)
- Per-segment settings (IP, Port, Enabled, SaveCSV, DBTable)
- CSV output directory
- DB sync interval

### 2. Decoder (decoder/decoder.go)

Two distinct decoding paths:

**NSE Decoder:**
- Receives LZO-compressed packets
- Skips 8-byte header
- Decompresses using LZO algorithm
- Parses Message Type 7208 (Market By Price)
- All values are Big-Endian

**BSE Decoder:**
- Receives raw (uncompressed) packets
- 36-byte header + N×264-byte records
- Parses Message Types 2020 (Equity) and 2021 (Derivatives)
- All values are Little-Endian
- Token at offset 0, LTP at offset 36 (in paise)

### 3. Segment Handler (segment/segment.go)

Each segment runs independently:
- Joins multicast group
- Receives UDP packets
- Passes to appropriate decoder (NSE or BSE)
- Maintains in-memory Token→LTP map
- Exports to CSV if enabled
- Provides statistics

### 4. Database (database/database.go)

SQL Server operations:
- Auto-creates tables with schema: `Token INT PRIMARY KEY, LTP DECIMAL(18,2), UpdatedAt DATETIME2`
- UPSERT operations (MERGE statement)
- Batch inserts for performance
- Column migration for existing tables

## Data Flow

1. **Packet Reception**
   - UDP multicast packet arrives
   - Segment handler receives and queues packet

2. **Decoding**
   - NSE: Decompress LZO → Parse Big-Endian Message 7208
   - BSE: Parse Little-Endian 36-byte header + records

3. **Processing**
   - Extract Token and LTP from each record
   - Update in-memory TokenLTPMap
   - Export to CSV (if enabled)

4. **Database Sync**
   - Every 5 seconds (configurable)
   - Batch UPSERT all Token→LTP pairs
   - UpdatedAt column tracks last update time

## Protocol Details

### NSE Message 7208 Structure

```
Header (8 bytes) - Skipped
Compressed Data (LZO)

After decompression:
- Packet Header: 108 bytes
  - No. of packets at offset 58-60 (Big-Endian uint16)
- Each record: Variable length
  - Token: offset 0-4 (Big-Endian int32)
  - LTP: offset 64-68 (Big-Endian int32, paise)
  - Other fields: Open, High, Low, Close, Volume, etc.
```

### BSE Message 2020/2021 Structure

```
Header: 36 bytes
- Message Type: offset 8-10 (Little-Endian uint16)

Record: 264 bytes each
- Token: offset 0-4 (Little-Endian uint32)
- Open: offset 4-8 (Little-Endian int32, paise)
- High: offset 12-16 (Little-Endian int32, paise)
- Low: offset 16-20 (Little-Endian int32, paise)
- LTP: offset 36-40 (Little-Endian int32, paise)
- Volume: offset 24-28 (Little-Endian int32)
- ATP: offset 84-88 (Little-Endian int32, paise)
- Order Book: offset 104+ (5 levels × 32 bytes)
```

## Market Hours Control

The application respects market trading hours:
- **Start Time:** Configurable (default 09:00)
- **End Time:** Configurable (default 15:30)
- Packets received outside market hours are ignored
- Database sync only occurs during market hours

## Error Handling

- Network errors: Logged and continued
- Decompression errors: Counted in statistics
- Database errors: Logged with retry mechanism
- Graceful shutdown on SIGINT/SIGTERM

## Statistics Tracking

Each segment tracks:
- Total packets received
- Compressed packets count
- Decompressed packets count
- Decompression errors
- Total messages processed
- Records saved to CSV/DB

## Configuration Example

```env
# Database
DB_SERVER=192.168.102.120
DB_PORT=1433
DB_NAME=AO
DB_USER=sa
DB_PASSWORD=your_password

# Market Hours
MARKET_START_TIME=09:00
MARKET_END_TIME=15:30

# NSE Cash Market
NSE_CM_MULTICAST_IP=233.1.2.5
NSE_CM_PORT=8222
NSE_CM_ENABLED=true
NSE_CM_SAVE_CSV=true
NSE_CM_DB_TABLE=NSE_CM_LTP

# BSE Cash Market
BSE_CM_MULTICAST_IP=239.1.2.5
BSE_CM_PORT=26001
BSE_CM_ENABLED=true
BSE_CM_SAVE_CSV=true
BSE_CM_DB_TABLE=BSE_CM_LTP
```

## Building & Running

```bash
# Build
cd market-feed-server
go build -o market-feed-server.exe

# Run
./market-feed-server.exe
```

## Dependencies

- Go 1.21+
- SQL Server ODBC Driver 17
- github.com/joho/godotenv
- github.com/denisenkom/go-mssqldb
