from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

# NEW: imports for validations and a barrier task
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.exceptions import AirflowException
from airflow.operators.empty import EmptyOperator

# Default arguments for DAG
default_args = {
    'owner': 'vaheedur',
    'retries': 1,
    'retry_delay': timedelta(minutes=1)
}

# -------------------------
# Your original SQL blocks
create_user_session_channel = """
CREATE TABLE IF NOT EXISTS dev.raw_data.user_session_channel (
    userId int not NULL,
    sessionId varchar(32) primary key,
    channel varchar(32) default 'direct'
);
"""

create_session_timestamp = """
CREATE TABLE IF NOT EXISTS dev.raw_data.session_timestamp (
    sessionId varchar(32) primary key,
    ts timestamp
);
"""

create_s3_stage = """
CREATE OR REPLACE STAGE dev.raw_data.blob_stage
url = 's3://s3-geospatial/readonly/'
file_format = (type = csv, skip_header = 1, field_optionally_enclosed_by = '"');
"""

copy_user_session_channel = """
COPY INTO dev.raw_data.user_session_channel
FROM @dev.raw_data.blob_stage/user_session_channel.csv;
"""

copy_session_timestamp = """
COPY INTO dev.raw_data.session_timestamp
FROM @dev.raw_data.blob_stage/session_timestamp.csv;
"""
# -------------------------

# Helper for validations (NEW)
def _fail_if_rows(sql: str):
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    rows = hook.get_records(sql)
    if rows:
        raise AirflowException(f"Duplicate check failed. Example row: {rows[0]}")

with DAG(
    'elt_process_to_snowflake',
    default_args=default_args,
    description='ELT pipeline for loading data from S3 to Snowflake tables',
    schedule_interval=timedelta(days=1),
    start_date=days_ago(1),
    catchup=False,
) as dag:

    # Your original tasks
    create_user_session_channel_task = SnowflakeOperator(
        task_id='create_user_session_channel',
        sql=create_user_session_channel,
        snowflake_conn_id='snowflake_conn'
    )

    create_session_timestamp_task = SnowflakeOperator(
        task_id='create_session_timestamp',
        sql=create_session_timestamp,
        snowflake_conn_id='snowflake_conn'
    )

    create_s3_stage_task = SnowflakeOperator(
        task_id='create_s3_stage',
        sql=create_s3_stage,
        snowflake_conn_id='snowflake_conn'
    )

    copy_user_session_channel_task = SnowflakeOperator(
        task_id='copy_user_session_channel',
        sql=copy_user_session_channel,
        snowflake_conn_id='snowflake_conn'
    )

    copy_session_timestamp_task = SnowflakeOperator(
        task_id='copy_session_timestamp',
        sql=copy_session_timestamp,
        snowflake_conn_id='snowflake_conn'
    )

    # NEW: barrier to avoid list >> list
    wait_for_loads = EmptyOperator(task_id='wait_for_loads')

    # NEW: duplicate checks
    validate_dup_user_session_channel = PythonOperator(
        task_id='validate_dup_user_session_channel',
        python_callable=lambda: _fail_if_rows("""
            SELECT sessionId, COUNT(*) AS cnt
            FROM DEV.RAW_DATA.USER_SESSION_CHANNEL
            GROUP BY 1 HAVING COUNT(*) > 1
            LIMIT 1;
        """),
    )

    validate_dup_session_timestamp = PythonOperator(
        task_id='validate_dup_session_timestamp',
        python_callable=lambda: _fail_if_rows("""
            SELECT sessionId, COUNT(*) AS cnt
            FROM DEV.RAW_DATA.SESSION_TIMESTAMP
            GROUP BY 1 HAVING COUNT(*) > 1
            LIMIT 1;
        """),
    )

    validate_no_exact_dups_joined = PythonOperator(
        task_id='validate_no_exact_dups_joined',
        python_callable=lambda: _fail_if_rows("""
            WITH joined AS (
                SELECT u.userId, u.sessionId, s.ts, u.channel
                FROM DEV.RAW_DATA.USER_SESSION_CHANNEL u
                JOIN DEV.RAW_DATA.SESSION_TIMESTAMP s
                  ON u.sessionId = s.sessionId
            )
            SELECT userId, sessionId, ts, channel, COUNT(*) AS dup_cnt
            FROM joined
            GROUP BY 1,2,3,4
            HAVING COUNT(*) > 1
            LIMIT 1;
        """),
    )

    # Your original dependencies
    [create_user_session_channel_task, create_session_timestamp_task] >> create_s3_stage_task
    create_s3_stage_task >> [copy_user_session_channel_task, copy_session_timestamp_task]

    # NEW: safe fan-in then fan-out (avoids list >> list)
    [copy_user_session_channel_task, copy_session_timestamp_task] >> wait_for_loads
    wait_for_loads >> [
        validate_dup_user_session_channel,
        validate_dup_session_timestamp,
        validate_no_exact_dups_joined,
    ]
