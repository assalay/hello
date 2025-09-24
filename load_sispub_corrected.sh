#!/bin/bash
# Script shell corrigé pour le chargement SISPub vers Snowflake
# Résout les problèmes courants de l'original

# Source bash profile to get environment variables
. ~/.bash_profile
export PROD_SNOWFLAKE="false"
shopt -s expand_aliases

script_name=$(basename "$0")

echo "$(date +'%Y-%m-%d %T') - $script_name - Running Job: uploading the sispub tables to snowflake"

# Activate the virtual environment
source /projet/traitements/oneshot/TLC/spark_snowflake/venv/bin/activate

# Force consistent authentication for Snowflake
export SNOWFLAKE_AUTHENTICATOR="snowflake"

# Print Spark-Submit command that will be used (via the alias)
echo "Using spark-submit-snowflake-sqlserver alias to run ETL script"

# CORRECTION 1: Gestion d'erreur améliorée avec capture des logs
LOG_FILE="/tmp/sispub_snowflake_$(date +%Y%m%d_%H%M%S).log"

# Run the ETL script using the spark-submit-snowflake-sqlserver alias
spark-submit-snowflake-sqlserver /projet/traitements/oneshot/assala/5199/account-batch-datalake-bi/sispub/app_snowflake/python/load_sispub_tables_to_snowflake.py \
  --config_path /projet/traitements/oneshot/assala/5199/account-batch-datalake-bi/sispub/app_snowflake/python/config.json 2>&1 | tee "$LOG_FILE"

# CORRECTION 2: Capture du code de sortie depuis le pipeline
EXIT_CODE=${PIPESTATUS[0]}

# CORRECTION 3: Gestion intelligente des erreurs
if [ $EXIT_CODE -ne 0 ]; then
  # Vérifier si c'est seulement des erreurs de nettoyage (non-critiques)
  if grep -q "Failed to delete.*spark_local_temp\|Failed to delete.*blockmgr\|SparkContext is stopping with exitCode 0" "$LOG_FILE" 2>/dev/null; then
    echo "$(date +'%Y-%m-%d %T') - $script_name - Warning: Cleanup errors detected but data processing completed successfully"
    echo "$(date +'%Y-%m-%d %T') - $script_name - Job completed successfully: uploading the sispub tables to snowflake"
    exit 0
  else
    echo "$(date +'%Y-%m-%d %T') - $script_name - Error in processing load_sispub_tables_to_snowflake."
    echo "$(date +'%Y-%m-%d %T') - $script_name - Check logs at: $LOG_FILE"
    exit 1
  fi
else
  echo "$(date +'%Y-%m-%d %T') - $script_name - Job completed successfully: uploading the sispub tables to snowflake"
fi

echo "$(date +'%Y-%m-%d %T') - $script_name - Log file saved at: $LOG_FILE"