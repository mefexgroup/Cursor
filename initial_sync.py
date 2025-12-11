#!/usr/bin/env python3
"""
Initial bulk sync script for copying existing data from MariaDB to ClickHouse.
Run this before starting continuous replication for large tables.
"""

import json
import sys
import logging
import pymysql
from clickhouse_driver import Client as ClickHouseClient
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def load_config(config_path='config.json'):
    """Load configuration."""
    with open(config_path, 'r') as f:
        return json.load(f)

def sync_table(mysql_conn, ch_client, database, table, batch_size=10000):
    """Sync a single table from MariaDB to ClickHouse."""
    ch_config = load_config()['clickhouse']
    ch_database = ch_config.get('database', 'default')
    
    logger.info(f"Syncing table {database}.{table}...")
    
    # Get row count
    with mysql_conn.cursor() as cursor:
        cursor.execute(f"SELECT COUNT(*) FROM `{database}`.`{table}`")
        total_rows = cursor.fetchone()[0]
    
    logger.info(f"Total rows to sync: {total_rows}")
    
    if total_rows == 0:
        logger.info(f"Table {table} is empty, skipping")
        return
    
    # Fetch data in batches
    offset = 0
    synced_rows = 0
    
    with mysql_conn.cursor(pymysql.cursors.DictCursor) as cursor:
        while offset < total_rows:
            cursor.execute(
                f"SELECT * FROM `{database}`.`{table}` LIMIT {batch_size} OFFSET {offset}"
            )
            rows = cursor.fetchall()
            
            if not rows:
                break
            
            # Prepare data for ClickHouse
            if rows:
                columns = list(rows[0].keys())
                values = []
                for row in rows:
                    values.append([row[col] for col in columns])
                
                # Insert into ClickHouse
                try:
                    insert_sql = f"INSERT INTO `{ch_database}`.`{table}` ({', '.join([f'`{c}`' for c in columns])}) VALUES"
                    ch_client.execute(insert_sql, values)
                    synced_rows += len(values)
                    logger.info(f"Synced {synced_rows}/{total_rows} rows ({synced_rows*100//total_rows}%)")
                except Exception as e:
                    logger.error(f"Error inserting batch: {e}")
                    raise
            
            offset += batch_size
    
    logger.info(f"Completed syncing {table}: {synced_rows} rows")

def main():
    """Main entry point."""
    config_path = sys.argv[1] if len(sys.argv) > 1 else 'config.json'
    config = load_config(config_path)
    
    # Connect to databases
    mysql_config = config['mariadb']
    mysql_conn = pymysql.connect(
        host=mysql_config['host'],
        port=mysql_config.get('port', 3306),
        user=mysql_config['user'],
        password=mysql_config['password'],
        database=mysql_config['database'],
        charset='utf8mb4'
    )
    
    ch_config = config['clickhouse']
    ch_client = ClickHouseClient(
        host=ch_config['host'],
        port=ch_config.get('port', 9000),
        user=ch_config['user'],
        password=ch_config.get('password', ''),
        database=ch_config.get('database', 'default')
    )
    
    database = mysql_config['database']
    tables = config.get('tables', [])
    
    if not tables:
        # Get all tables
        with mysql_conn.cursor() as cursor:
            cursor.execute(f"SHOW TABLES FROM `{database}`")
            tables = [row[0] for row in cursor.fetchall()]
    
    logger.info(f"Starting initial sync for {len(tables)} tables...")
    
    for table in tables:
        try:
            sync_table(mysql_conn, ch_client, database, table)
        except Exception as e:
            logger.error(f"Failed to sync table {table}: {e}")
            continue
    
    mysql_conn.close()
    logger.info("Initial sync completed!")

if __name__ == '__main__':
    main()
