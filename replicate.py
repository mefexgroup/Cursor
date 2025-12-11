#!/usr/bin/env python3
"""
Continuous replication from MariaDB to ClickHouse.
Reads MariaDB binlog and applies changes to ClickHouse in real-time.
"""

import os
import sys
import json
import logging
import time
import signal
from datetime import datetime
from typing import Dict, List, Optional, Any
from threading import Lock
import pymysql
from pymysqlreplication import BinLogStreamReader
from pymysqlreplication.row_event import (
    DeleteRowsEvent,
    UpdateRowsEvent,
    WriteRowsEvent,
)
from pymysqlreplication.event import QueryEvent
from clickhouse_driver import Client as ClickHouseClient
from clickhouse_driver.errors import Error as ClickHouseError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('replication.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

class MariaDBToClickHouseReplicator:
    """Handles continuous replication from MariaDB to ClickHouse."""
    
    def __init__(self, config_path: str = 'config.json'):
        """Initialize replicator with configuration."""
        self.config = self._load_config(config_path)
        self.running = True
        self.lock = Lock()
        self.last_position = self._load_position()
        
        # Initialize database connections
        self.mysql_conn = self._connect_mysql()
        self.ch_client = self._connect_clickhouse()
        
        # Track table schemas
        self.table_schemas = {}
        self._load_table_schemas()
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _load_config(self, config_path: str) -> Dict[str, Any]:
        """Load configuration from JSON file."""
        try:
            with open(config_path, 'r') as f:
                config = json.load(f)
            logger.info(f"Configuration loaded from {config_path}")
            return config
        except FileNotFoundError:
            logger.error(f"Configuration file {config_path} not found")
            sys.exit(1)
        except json.JSONDecodeError as e:
            logger.error(f"Invalid JSON in configuration file: {e}")
            sys.exit(1)
    
    def _connect_mysql(self) -> pymysql.Connection:
        """Establish connection to MariaDB."""
        mysql_config = self.config['mariadb']
        try:
            conn = pymysql.connect(
                host=mysql_config['host'],
                port=mysql_config.get('port', 3306),
                user=mysql_config['user'],
                password=mysql_config['password'],
                charset='utf8mb4'
            )
            logger.info("Connected to MariaDB")
            return conn
        except Exception as e:
            logger.error(f"Failed to connect to MariaDB: {e}")
            sys.exit(1)
    
    def _connect_clickhouse(self) -> ClickHouseClient:
        """Establish connection to ClickHouse."""
        ch_config = self.config['clickhouse']
        try:
            client = ClickHouseClient(
                host=ch_config['host'],
                port=ch_config.get('port', 9000),
                user=ch_config['user'],
                password=ch_config.get('password', ''),
                database=ch_config.get('database', 'default'),
                connect_timeout=10
            )
            logger.info("Connected to ClickHouse")
            return client
        except Exception as e:
            logger.error(f"Failed to connect to ClickHouse: {e}")
            sys.exit(1)
    
    def _load_table_schemas(self):
        """Load table schemas from MariaDB and ensure they exist in ClickHouse."""
        mysql_config = self.config['mariadb']
        database = mysql_config['database']
        tables = self.config.get('tables', [])
        
        if not tables:
            # Get all tables from database
            with self.mysql_conn.cursor() as cursor:
                cursor.execute(f"SHOW TABLES FROM `{database}`")
                tables = [row[0] for row in cursor.fetchall()]
        
        logger.info(f"Processing {len(tables)} tables")
        
        for table in tables:
            try:
                # Get table schema from MariaDB
                with self.mysql_conn.cursor() as cursor:
                    cursor.execute(f"DESCRIBE `{database}`.`{table}`")
                    columns = cursor.fetchall()
                
                # Create ClickHouse table if it doesn't exist
                self._ensure_clickhouse_table(database, table, columns)
                
                # Store schema for later use
                self.table_schemas[f"{database}.{table}"] = columns
                
            except Exception as e:
                logger.error(f"Error processing table {table}: {e}")
                continue
    
    def _ensure_clickhouse_table(self, database: str, table: str, columns: List[tuple]):
        """Ensure ClickHouse table exists with correct schema."""
        ch_config = self.config['clickhouse']
        ch_database = ch_config.get('database', 'default')
        
        # Map MySQL types to ClickHouse types
        type_mapping = {
            'tinyint': 'Int8',
            'smallint': 'Int16',
            'mediumint': 'Int32',
            'int': 'Int32',
            'bigint': 'Int64',
            'float': 'Float32',
            'double': 'Float64',
            'decimal': 'Decimal64(2)',
            'char': 'String',
            'varchar': 'String',
            'text': 'String',
            'mediumtext': 'String',
            'longtext': 'String',
            'blob': 'String',
            'mediumblob': 'String',
            'longblob': 'String',
            'date': 'Date',
            'datetime': 'DateTime',
            'timestamp': 'DateTime',
            'time': 'String',
            'year': 'Int16',
            'json': 'String',
            'enum': 'String',
            'set': 'String',
        }
        
        # Build column definitions
        column_defs = []
        for col in columns:
            col_name = col[0]
            col_type = col[1].lower()
            nullable = col[2] == 'YES'
            
            # Extract base type
            base_type = col_type.split('(')[0].split()[0]
            ch_type = type_mapping.get(base_type, 'String')
            
            # Handle nullable
            if nullable:
                ch_type = f'Nullable({ch_type})'
            
            column_defs.append(f"`{col_name}` {ch_type}")
        
        # Create database if it doesn't exist
        try:
            self.ch_client.execute(f"CREATE DATABASE IF NOT EXISTS `{ch_database}`")
        except Exception as e:
            logger.warning(f"Database creation warning: {e}")
        
        # Create table
        create_table_sql = f"""
        CREATE TABLE IF NOT EXISTS `{ch_database}`.`{table}`
        (
            {', '.join(column_defs)},
            `_replicated_at` DateTime DEFAULT now()
        )
        ENGINE = MergeTree()
        ORDER BY tuple()
        """
        
        try:
            self.ch_client.execute(create_table_sql)
            logger.info(f"Ensured ClickHouse table exists: {ch_database}.{table}")
        except Exception as e:
            logger.error(f"Error creating ClickHouse table {table}: {e}")
            raise
    
    def _load_position(self) -> Dict[str, Any]:
        """Load last replication position from file."""
        position_file = self.config.get('position_file', 'position.json')
        try:
            if os.path.exists(position_file):
                with open(position_file, 'r') as f:
                    position = json.load(f)
                logger.info(f"Loaded position: {position}")
                return position
        except Exception as e:
            logger.warning(f"Could not load position file: {e}")
        
        return {
            'log_file': None,
            'log_pos': None
        }
    
    def _save_position(self, log_file: str, log_pos: int):
        """Save replication position to file."""
        position_file = self.config.get('position_file', 'position.json')
        position = {
            'log_file': log_file,
            'log_pos': log_pos,
            'updated_at': datetime.now().isoformat()
        }
        
        try:
            with open(position_file, 'w') as f:
                json.dump(position, f, indent=2)
            self.last_position = position
        except Exception as e:
            logger.error(f"Failed to save position: {e}")
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully."""
        logger.info(f"Received signal {signum}, shutting down gracefully...")
        self.running = False
    
    def _convert_value(self, value: Any, mysql_type: str) -> Any:
        """Convert MySQL value to ClickHouse-compatible format."""
        if value is None:
            return None
        
        mysql_type_lower = mysql_type.lower()
        
        # Handle datetime types
        if 'datetime' in mysql_type_lower or 'timestamp' in mysql_type_lower:
            if isinstance(value, datetime):
                return value
            elif isinstance(value, str):
                try:
                    return datetime.fromisoformat(value.replace('Z', '+00:00'))
                except:
                    return value
        
        # Handle date types
        if 'date' in mysql_type_lower and 'time' not in mysql_type_lower:
            if isinstance(value, str):
                return value
        
        # Handle JSON types
        if 'json' in mysql_type_lower:
            if isinstance(value, (dict, list)):
                return json.dumps(value)
        
        return value
    
    def _apply_insert(self, database: str, table: str, row: Dict[str, Any]):
        """Apply INSERT operation to ClickHouse."""
        ch_config = self.config['clickhouse']
        ch_database = ch_config.get('database', 'default')
        
        if not row:
            return
        
        columns = list(row.keys())
        values = [self._convert_value(row[col], 'String') for col in columns]
        
        try:
            insert_sql = f"INSERT INTO `{ch_database}`.`{table}` ({', '.join([f'`{c}`' for c in columns])}) VALUES"
            self.ch_client.execute(insert_sql, [values])
            logger.debug(f"Inserted row into {ch_database}.{table}")
        except ClickHouseError as e:
            logger.error(f"ClickHouse insert error for {table}: {e}")
    
    def _apply_update(self, database: str, table: str, before: Dict[str, Any], after: Dict[str, Any]):
        """Apply UPDATE operation to ClickHouse."""
        ch_config = self.config['clickhouse']
        ch_database = ch_config.get('database', 'default')
        
        # ClickHouse doesn't support UPDATE directly, so we use ALTER TABLE DELETE + INSERT
        # For better performance with large tables, we'll use mutations
        
        # Build WHERE clause from before values (primary key or all columns)
        where_parts = []
        for key, value in before.items():
            if value is None:
                where_parts.append(f"`{key}` IS NULL")
            else:
                where_parts.append(f"`{key}` = {self._format_value(value)}")
        
        where_clause = " AND ".join(where_parts)
        
        try:
            # Delete old row
            delete_sql = f"ALTER TABLE `{ch_database}`.`{table}` DELETE WHERE {where_clause}"
            self.ch_client.execute(delete_sql)
            
            # Insert new row
            self._apply_insert(database, table, after)
            
            logger.debug(f"Updated row in {ch_database}.{table}")
        except ClickHouseError as e:
            logger.error(f"ClickHouse update error for {table}: {e}")
    
    def _apply_delete(self, database: str, table: str, row: Dict[str, Any]):
        """Apply DELETE operation to ClickHouse."""
        ch_config = self.config['clickhouse']
        ch_database = ch_config.get('database', 'default')
        
        # Build WHERE clause
        where_parts = []
        for key, value in row.items():
            if value is None:
                where_parts.append(f"`{key}` IS NULL")
            else:
                where_parts.append(f"`{key}` = {self._format_value(value)}")
        
        where_clause = " AND ".join(where_parts)
        
        try:
            delete_sql = f"ALTER TABLE `{ch_database}`.`{table}` DELETE WHERE {where_clause}"
            self.ch_client.execute(delete_sql)
            logger.debug(f"Deleted row from {ch_database}.{table}")
        except ClickHouseError as e:
            logger.error(f"ClickHouse delete error for {table}: {e}")
    
    def _format_value(self, value: Any) -> str:
        """Format value for SQL query."""
        if value is None:
            return 'NULL'
        elif isinstance(value, str):
            return f"'{value.replace(chr(39), chr(39)+chr(39))}'"
        elif isinstance(value, (int, float)):
            return str(value)
        elif isinstance(value, datetime):
            return f"'{value.isoformat()}'"
        elif isinstance(value, (dict, list)):
            return f"'{json.dumps(value)}'"
        else:
            return f"'{str(value)}'"
    
    def _process_binlog_event(self, binlog_event):
        """Process a single binlog event."""
        database = self.config['mariadb']['database']
        
        if isinstance(binlog_event, QueryEvent):
            # Handle DDL events if needed
            query = binlog_event.query.decode('utf-8') if isinstance(binlog_event.query, bytes) else binlog_event.query
            logger.debug(f"Query event: {query[:100]}")
            return
        
        if isinstance(binlog_event, WriteRowsEvent):
            table = binlog_event.table
            for row in binlog_event.rows:
                row_dict = {k: v for k, v in row["values"].items()}
                self._apply_insert(database, table, row_dict)
        
        elif isinstance(binlog_event, UpdateRowsEvent):
            table = binlog_event.table
            for row in binlog_event.rows:
                before = {k: v for k, v in row["before_values"].items()}
                after = {k: v for k, v in row["after_values"].items()}
                self._apply_update(database, table, before, after)
        
        elif isinstance(binlog_event, DeleteRowsEvent):
            table = binlog_event.table
            for row in binlog_event.rows:
                row_dict = {k: v for k, v in row["values"].items()}
                self._apply_delete(database, table, row_dict)
    
    def replicate(self):
        """Start continuous replication."""
        mysql_config = self.config['mariadb']
        database = mysql_config['database']
        
        logger.info("Starting replication...")
        
        # Get server ID for replication
        server_id = self.config.get('server_id', 100)
        
        # Determine starting position
        log_file = self.last_position.get('log_file')
        log_pos = self.last_position.get('log_pos')
        
        if not log_file:
            # Get current binlog position
            with self.mysql_conn.cursor() as cursor:
                cursor.execute("SHOW MASTER STATUS")
                result = cursor.fetchone()
                if result:
                    log_file = result[0]
                    log_pos = result[1]
                    logger.info(f"Starting from current position: {log_file}:{log_pos}")
        
        try:
            stream = BinLogStreamReader(
                connection_settings={
                    'host': mysql_config['host'],
                    'port': mysql_config.get('port', 3306),
                    'user': mysql_config['user'],
                    'passwd': mysql_config['password'],
                },
                server_id=server_id,
                only_events=[DeleteRowsEvent, WriteRowsEvent, UpdateRowsEvent, QueryEvent],
                only_schemas=[database],
                log_file=log_file,
                log_pos=log_pos,
                resume_stream=True
            )
            
            logger.info("Binlog stream started, processing events...")
            
            for binlog_event in stream:
                if not self.running:
                    logger.info("Stopping replication...")
                    break
                
                try:
                    self._process_binlog_event(binlog_event)
                    
                    # Save position periodically
                    if binlog_event.packet.log_pos:
                        self._save_position(
                            binlog_event.packet.log_file,
                            binlog_event.packet.log_pos
                        )
                
                except Exception as e:
                    logger.error(f"Error processing binlog event: {e}", exc_info=True)
                    # Continue processing despite errors
                    time.sleep(1)
            
            stream.close()
            
        except KeyboardInterrupt:
            logger.info("Replication interrupted by user")
        except Exception as e:
            logger.error(f"Replication error: {e}", exc_info=True)
            raise
        finally:
            self._cleanup()
    
    def _cleanup(self):
        """Clean up resources."""
        logger.info("Cleaning up...")
        if hasattr(self, 'mysql_conn'):
            self.mysql_conn.close()
        logger.info("Replication stopped")

def main():
    """Main entry point."""
    config_path = sys.argv[1] if len(sys.argv) > 1 else 'config.json'
    
    replicator = MariaDBToClickHouseReplicator(config_path)
    replicator.replicate()

if __name__ == '__main__':
    main()
