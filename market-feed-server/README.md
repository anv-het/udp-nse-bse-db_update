# Market Feed Server

A centralized Go application for managing multiple stock market UDP feed servers for NSE and BSE segments.

## Features

- **Multi-Segment Support**: NSE CM, NSE FO, NSE INDEX, BSE CM, BSE FO, BSE INDEX
- **Dual Exchange Support**: NSE (LZO compressed, Big-Endian) and BSE (Raw, Little-Endian)
- **Configurable via .env**: Enable/disable segments, CSV/DB saving per segment
- **Market Hours Enforcement**: Operations only during configured market hours
- **Real-time Token → LTP Mapping**: Maintains latest prices in memory
- **Periodic Database Sync**: Configurable sync interval (default: 5 seconds)
- **CSV Export**: Per-segment CSV files with full market data
- **SQL Server Integration**: Automatic table creation with 3 columns (Token, LTP, UpdatedAt)
- **Graceful Shutdown**: Final sync before exit, proper resource cleanup

## Project Structure

```
market-feed-server/
├── main.go                 # Application entry point
├── go.mod                  # Go module definition
├── .env                    # Configuration file
├── config/
│   └── config.go          # Configuration loading and management
├── models/
│   └── models.go          # Data structures (MarketData, TokenLTPMap, etc.)
├── database/
│   ├── database.go        # SQL Server connection and operations
│   └── schema.sql         # Database schema definition
├── decoder/
│   ├── decoder.go         # UDP packet decoding logic (NSE & BSE)
│   └── lzo.go            # LZO decompression for NSE
├── segment/
│   └── segment.go         # Segment handler (UDP listener, processor, CSV writer)
├── docs/
│   └── ARCHITECTURE.md    # Detailed architecture documentation
└── csv_output/            # Output directory for CSV files
```

## Quick Start

### 1. Install Dependencies

```bash
cd market-feed-server
go mod tidy
```

### 2. Configure .env

Edit `.env` file to configure:
- Market hours
- Segment multicast IPs and ports
- CSV/DB saving per segment
- Database connection details

### 3. Run the Application

```bash
go run ./...
```

Or build and run:

```bash
go build -o market-feed-server.exe ./...
./market-feed-server.exe
```

## Configuration

### Market Timing

```env
MARKET_START_TIME=09:15:00
MARKET_END_TIME=15:30:00
```

### Segment Configuration

Each segment has the following configuration options:

```env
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

### Database Configuration

```env
DB_SERVER=192.168.102.120
DB_PORT=1433
DB_NAME=AO
DB_USER=sa
DB_PASSWORD=your_password
DB_SYNC_INTERVAL=5
```

### Data Save Interval

```env
DATA_SAVE_DURATION_SECONDS=10
```

## Database Tables

The application automatically creates tables with the following structure:

| Column | Type | Description |
|--------|------|-------------|
| Token | INT (PK) | Instrument token |
| LTP | DECIMAL(18,2) | Last Traded Price (in Rupees) |

Tables created:
- `LIVE_UDP_NSE_CM`
- `LIVE_UDP_NSE_FO`
- `LIVE_UDP_NSE_INDEX`
- `LIVE_UDP_BSE_CM`
- `LIVE_UDP_BSE_FO`
- `LIVE_UDP_BSE_INDEX`

## DB Save Behavior

On each save cycle (every N seconds):
1. **TRUNCATE** the table (removes all existing data)
2. **INSERT** all latest Token + LTP values

This ensures the table always contains the most recent snapshot of all prices.

## Market Time Control

- Operations (CSV writing, DB saving) only occur during market hours
- Outside market hours:
  - UDP packets are still received
  - Token → LTP map is NOT updated
  - No CSV writing
  - No DB operations

## CSV Output

CSV files are created per segment with the following naming convention:
```
csv_output/{SEGMENT_TYPE}_{YYYYMMDD_HHMMSS}.csv
```

Example: `csv_output/NSE_CM_20260129_091500.csv`

## Graceful Shutdown

When you press `Ctrl+C`:
1. Final database sync is performed
2. All UDP listeners are stopped
3. CSV files are flushed and closed
4. Database connections are closed
5. Final statistics are printed

## Statistics

The application displays statistics every 10 seconds:
- Total packets received
- Messages processed
- Unique tokens tracked
- Records saved
- Errors encountered
- Time until market close

## Dependencies

- `github.com/denisenkom/go-mssqldb` - SQL Server driver
- `github.com/joho/godotenv` - Environment file loading

## Requirements

- Go 1.21+
- Network access to multicast groups
- SQL Server with ODBC Driver 17 (for DB operations)

## Notes

- BSE parsing is a placeholder - implement based on BSE protocol specification
- The application handles LZO-compressed packets automatically
- Message code 7208 (Market By Price) is the primary message processed
