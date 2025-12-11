# MariaDB to ClickHouse Continuous Replication

A robust solution for continuously replicating data from a self-hosted MariaDB database to a self-hosted ClickHouse database. This tool reads MariaDB binlog events and applies changes to ClickHouse in real-time, supporting INSERT, UPDATE, and DELETE operations.

## Features

- ✅ **Continuous replication** via MariaDB binlog reading
- ✅ **Real-time sync** of INSERT, UPDATE, and DELETE operations
- ✅ **Resumable** - saves position and can resume after interruption
- ✅ **Handles large tables** efficiently
- ✅ **Automatic schema mapping** from MySQL types to ClickHouse types
- ✅ **Table filtering** - replicate specific tables or all tables
- ✅ **Docker support** for easy deployment
- ✅ **Error handling** and logging

## Prerequisites

- Python 3.8+ (if running directly)
- MariaDB 10.2+ with binlog enabled
- ClickHouse 20.3+
- MariaDB user with REPLICATION SLAVE privileges

## MariaDB Configuration

Enable binlog in your MariaDB configuration (`/etc/mysql/mariadb.conf.d/50-server.cnf` or `my.cnf`):

```ini
[mysqld]
log-bin=mysql-bin
server-id=1
binlog-format=ROW
binlog-row-image=FULL
```

Create a replication user:

```sql
CREATE USER 'replicator'@'%' IDENTIFIED BY 'your_secure_password';
GRANT REPLICATION SLAVE ON *.* TO 'replicator'@'%';
GRANT SELECT ON your_database.* TO 'replicator'@'%';
FLUSH PRIVILEGES;
```

## Installation

### Option 1: Direct Python Installation

1. Clone or download this repository
2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

3. Copy and configure:
   ```bash
   cp config.json.example config.json
   # Edit config.json with your database credentials
   ```

4. Run the replicator:
   ```bash
   python replicate.py config.json
   ```

### Option 2: Docker Deployment

1. Copy and configure:
   ```bash
   cp config.json.example config.json
   # Edit config.json with your database credentials
   ```

2. Build and run:
   ```bash
   docker-compose up -d
   ```

   Or build manually:
   ```bash
   docker build -t mariadb-clickhouse-replicator .
   docker run -d \
     -v $(pwd)/config.json:/app/config.json:ro \
     -v $(pwd)/data:/app/data \
     --name replicator \
     mariadb-clickhouse-replicator
   ```

## Configuration

Edit `config.json`:

```json
{
  "mariadb": {
    "host": "your-mariadb-host",
    "port": 3306,
    "user": "replicator",
    "password": "your_password",
    "database": "your_database"
  },
  "clickhouse": {
    "host": "your-clickhouse-host",
    "port": 9000,
    "user": "default",
    "password": "",
    "database": "replicated_db"
  },
  "server_id": 100,
  "position_file": "position.json",
  "tables": []
}
```

### Configuration Options

- `mariadb`: MariaDB connection settings
  - `host`: MariaDB server hostname or IP
  - `port`: MariaDB port (default: 3306)
  - `user`: Username with replication privileges
  - `password`: User password
  - `database`: Source database name

- `clickhouse`: ClickHouse connection settings
  - `host`: ClickHouse server hostname or IP
  - `port`: ClickHouse native port (default: 9000)
  - `user`: ClickHouse username
  - `password`: ClickHouse password (empty for default)
  - `database`: Target database name

- `server_id`: Unique server ID for replication (default: 100)
- `position_file`: File to store replication position (default: "position.json")
- `tables`: List of specific tables to replicate (empty array = all tables)

## Usage

### Starting Replication

```bash
python replicate.py config.json
```

The replicator will:
1. Connect to MariaDB and ClickHouse
2. Load table schemas and create ClickHouse tables if needed
3. Start reading binlog from the last saved position (or current position)
4. Apply changes to ClickHouse in real-time

### Monitoring

- Logs are written to `replication.log` and stdout
- Replication position is saved to `position.json`
- Check logs for any errors or issues

### Stopping Replication

Press `Ctrl+C` to stop gracefully. The current position will be saved automatically.

## How It Works

1. **Binlog Reading**: Uses `pymysqlreplication` to read MariaDB binlog events
2. **Event Processing**: Processes WriteRowsEvent (INSERT), UpdateRowsEvent (UPDATE), and DeleteRowsEvent (DELETE)
3. **Schema Mapping**: Automatically maps MySQL data types to ClickHouse types
4. **Table Creation**: Creates ClickHouse tables with appropriate schema if they don't exist
5. **Change Application**: Applies changes to ClickHouse tables
6. **Position Tracking**: Saves binlog position to resume after restart

## Data Type Mapping

| MySQL Type | ClickHouse Type |
|------------|----------------|
| TINYINT    | Int8           |
| SMALLINT   | Int16          |
| INT        | Int32          |
| BIGINT     | Int64          |
| FLOAT      | Float32        |
| DOUBLE     | Float64        |
| DECIMAL    | Decimal64(2)   |
| VARCHAR    | String         |
| TEXT       | String         |
| DATE       | Date           |
| DATETIME   | DateTime       |
| TIMESTAMP  | DateTime       |
| JSON       | String         |

## Handling Large Tables

For initial sync of large tables, consider:

1. **Initial Load**: Use a separate tool (like `clickhouse-client` with `INSERT SELECT`) for initial bulk load
2. **Incremental Sync**: Start replication after initial load to catch up with changes
3. **Batching**: The replicator processes events one by one for consistency

## Troubleshooting

### Connection Issues

- Verify MariaDB binlog is enabled: `SHOW VARIABLES LIKE 'log_bin';`
- Check user privileges: `SHOW GRANTS FOR 'replicator'@'%';`
- Test ClickHouse connection: `clickhouse-client --host your-host`

### Replication Lag

- Check network latency between MariaDB and ClickHouse
- Monitor ClickHouse performance and disk I/O
- Consider increasing ClickHouse resources for large workloads

### Schema Mismatches

- Review logs for schema-related errors
- Manually adjust ClickHouse table schemas if needed
- The replicator will attempt to create tables automatically

### Position File Issues

- If replication starts from wrong position, delete `position.json`
- The replicator will start from current binlog position

## Performance Considerations

- **Network**: Ensure low latency between MariaDB and ClickHouse
- **ClickHouse**: Use MergeTree engine for better write performance
- **Batch Size**: Currently processes events individually for consistency
- **Monitoring**: Monitor replication lag and ClickHouse performance

## Security

- Store credentials securely in `config.json` (not in git)
- Use strong passwords for replication user
- Restrict network access to replication ports
- Consider using SSL/TLS for database connections (can be added to connection strings)

## Limitations

- DDL changes (ALTER TABLE, etc.) are not automatically replicated
- ClickHouse UPDATE operations use DELETE + INSERT (mutations)
- Some MySQL-specific types may need manual mapping
- Large transactions may take time to process

## License

This project is provided as-is for continuous replication between MariaDB and ClickHouse.

## Support

For issues or questions:
1. Check logs in `replication.log`
2. Verify configuration in `config.json`
3. Ensure MariaDB binlog is properly configured
4. Test database connections independently
