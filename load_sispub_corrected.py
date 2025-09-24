#!/usr/bin/env python3
"""
Script Snowflake SISPub corrigé - Version simplifiée et robuste
Résout les problèmes courants :
- Conflit de types de données  
- Erreurs de configuration
- Logique DELTA complexe
"""

import argparse
import json
import logging
import os
import sys
from datetime import datetime, timedelta
from typing import Dict, List, Any

# Import from the new snowflake_toolkit package
from snowflake_toolkit.snowflake_config import SnowflakeConfig
from snowflake_toolkit.orchestrator import SnowflakeManager

from pyspark.sql.functions import lit

# Database configuration
SQL_SERVER_DATABASE = os.getenv("SISPUB_DATABASE_NAME", "")
SQL_SERVER_HOST = os.getenv("SISPUB_DATABASE_HOST", "")
SQL_SERVER_USER = os.getenv("SISPUB_DATABASE_USER", "")
SQL_SERVER_PASSWORD = os.getenv("SISPUB_DATABASE_PWD", "")

SNOWFLAKE_CONFIG = SnowflakeConfig(
    database="ADDITI_DEV"
    if os.getenv("PROD_SNOWFLAKE", "false").lower() != "true"
    else "ADDITI",
    schema="BRUT",
    warehouse="WH_ETL",
    git_project="account-batch-datalake-bi",
    stage="load",
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[logging.StreamHandler()],
)
logger = logging.getLogger(__name__)


def lowercase_columns(df: Any) -> Any:
    """Convert all column names in a DataFrame to lowercase."""
    for col in df.columns:
        df = df.withColumnRenamed(col, col.lower())
    return df


def process_table(manager: SnowflakeManager, table_config: Dict, jdbc_url: str):
    """Process une table avec la logique simplifiée."""
    snowflake_table = table_config["snowflake_table"]
    
    # CORRECTION 1: Vérifier que target_table existe
    if "target_table" not in table_config:
        logger.error(f"Table config missing 'target_table' field for {snowflake_table}")
        return
        
    target_table = table_config["target_table"]
    logger.info(f"\nProcessing table: {target_table} -> Snowflake table: {snowflake_table}")

    is_delta = table_config.get("delta", False)
    is_partitioned = table_config.get("partitioned", False)
    
    if is_delta:
        # Get logday lower bound for last 3 days
        logday_start = (datetime.now() - timedelta(days=3)).strftime("%Y-%m-%d")
        query = table_config["queries"]["delta"]
        logger.info(f"Delta query found for table {target_table}")
        query = query.replace("logday", f"'{logday_start}'")
    else:
        query = table_config.get("query") or table_config["queries"].get("init")

    if not query:
        logger.error(f"No query found for table {target_table}")
        return

    logger.info(f"Executing query:\n{query}")
    
    try:
        spark = manager.spark.get_spark_session()
        
        # Read data from SQL Server
        df = (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", f"({query}) as tmp")
            .option("user", SQL_SERVER_USER)
            .option("password", SQL_SERVER_PASSWORD)
            .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
            .load()
        )
        
        df = lowercase_columns(df)
        logger.info(f"Successfully read {df.count()} rows from SQL Server")
        
        # CORRECTION 2: Ajouter logday seulement pour tables DELTA ou PARTITIONED (logique Hive)
        if is_delta or is_partitioned:
            logger.info(f"Adding logday column for {'delta' if is_delta else 'partitioned'} table")
            logday_value = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
            df = df.withColumn("logday", lit(logday_value))
        else:
            logger.info("No logday column added for non-partitioned table")

        # CORRECTION 3: Logique simplifiée pour DELTA
        if is_delta:
            logger.info("Delta mode: delete existing data for same logday and append new data")
            
            # Simple approach: DELETE + APPEND (évite les conflits de types)
            try:
                with manager.snowflake_client.connection as conn:
                    with conn.cursor() as cs:
                        # Delete existing data for the same logday
                        delete_sql = f"DELETE FROM {snowflake_table} WHERE logday = '{logday_value}'"
                        logger.info(f"Executing deletion: {delete_sql}")
                        cs.execute(delete_sql)
                        conn.commit()
                        logger.info(f"Deleted {cs.rowcount} records from {snowflake_table}")
            except Exception as e:
                logger.warning(f"Deletion failed (table may not exist): {e}")

            # Write new data
            sf_options = SNOWFLAKE_CONFIG.get_spark_options()
            logger.info(f"Writing {df.count()} rows to Snowflake table {snowflake_table}")
            df.write.format("snowflake").options(**sf_options).option(
                "dbtable", snowflake_table
            ).mode("append").save()
            
        else:
            # Full load: overwrite everything
            logger.info(f"Full load mode: overwriting table {snowflake_table}")
            sf_options = SNOWFLAKE_CONFIG.get_spark_options()
            df.write.format("snowflake").options(**sf_options).option(
                "dbtable", snowflake_table
            ).mode("overwrite").save()
            
        logger.info(f"Successfully processed {target_table}")
        
    except Exception as e:
        logger.error(f"Error processing table {target_table}: {str(e)}")
        raise


def main(config_path: str, tables_to_process: List[str]):
    """Main function avec gestion d'erreur améliorée."""
    try:
        with open(config_path) as f:
            config = json.load(f)

        tables = config["tables"]
        
        # CORRECTION 4: Paramètre tables_to_process optionnel (comme Hive)
        if not tables_to_process:
            tables_to_process = []
            for table in tables:
                if "target_table" in table:
                    tables_to_process.append(table["target_table"])
                else:
                    logger.warning(f"Skipping table without target_table: {table.get('snowflake_table', 'unknown')}")
            logger.info(f"No specific tables provided, processing all {len(tables_to_process)} valid tables")
        else:
            logger.info(f"Processing {len(tables_to_process)} specific tables: {tables_to_process}")

        jdbc_url = f"jdbc:sqlserver://{SQL_SERVER_HOST};databaseName={SQL_SERVER_DATABASE}"
        logger.info(f"SQL Server connection: {SQL_SERVER_HOST}/{SQL_SERVER_DATABASE}")

        # Initialize Snowflake components
        manager = SnowflakeManager(SNOWFLAKE_CONFIG, app_name="SISPubToSnowflake")
        logger.info("SnowflakeManager initialized successfully")

        logday_value = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
        logger.info(f"Using logday: {logday_value}")

        # Process tables
        processed_count = 0
        for table_config in tables:
            # CORRECTION 5: Vérifier l'existence des champs requis
            if "target_table" not in table_config:
                logger.warning(f"Skipping table without target_table: {table_config.get('snowflake_table', 'unknown')}")
                continue
                
            target_table = table_config["target_table"]
            if target_table in tables_to_process:
                try:
                    process_table(manager, table_config, jdbc_url)
                    processed_count += 1
                except Exception as e:
                    logger.error(f"Failed to process table {target_table}: {e}")
                    # Continue avec les autres tables au lieu de s'arrêter
                    continue
            else:
                logger.debug(f"Skipping table {target_table} (not in processing list)")
                
        logger.info(f"Processing completed. Successfully processed {processed_count} tables.")
        
    except Exception as e:
        logger.error(f"Fatal error in main: {str(e)}")
        sys.exit(1)
    finally:
        if "manager" in locals():
            try:
                manager.close()
                logger.info("All resources cleaned up")
            except Exception as e:
                logger.warning(f"Error during cleanup: {e}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Load SISPub data from SQL Server to Snowflake - Version Corrigée"
    )
    parser.add_argument(
        "--config_path", required=True, help="Path to the JSON configuration file"
    )
    parser.add_argument(
        "--tables_to_process",
        nargs="*",  # Changé de "+" à "*" pour rendre optionnel
        help="List of tables to process (optional - processes all if not specified)",
    )
    args = parser.parse_args()
    main(args.config_path, args.tables_to_process)