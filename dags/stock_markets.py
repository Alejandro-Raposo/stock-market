from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from airflow.sensors.base import PokeReturnValue
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.slack.notifications.slack import SlackNotifier
from datetime import datetime
from include.stock_market.tasks import _get_stock_prices, _store_prices, _get_formatted_csv, BUCKET_NAME
import pandas as pd

symbol = 'NVDA'

@dag(
    dag_id='stock_market',
    start_date=datetime(2026, 1, 1),
    schedule='@daily',
    catchup=False,
    tags=['stock_market'],
    on_success_callback=[
        SlackNotifier(
            slack_conn_id='slack', 
            text='The DAG stock_market has succeeded! 🚀',
            channel='#general',
        )
    ],
    on_failure_callback=[
        SlackNotifier(
            slack_conn_id='slack',
            text='The DAG stock_market has failed 🔴',
            channel='#general',
        )
    ]
)
def stock_market():

    @task.sensor(poke_interval=30, timeout=300, mode='poke')
    def is_api_available() -> PokeReturnValue:
        import requests
        api = BaseHook.get_connection('stock_api')
        url = f"{api.host}{api.extra_dejson['endpoint']}".replace('{symbol}', symbol)
        
        print(f"Checking URL: {url}")
        
        response = requests.get(url, headers=api.extra_dejson['headers'])
        result = response.json().get('chart', {}).get('result')
        condition = result is not None
        return PokeReturnValue(is_done=condition, xcom_value=url)

    get_stock_prices = PythonOperator(
        task_id='get_stock_prices',
        python_callable=_get_stock_prices,
        op_kwargs={'url': '{{ ti.xcom_pull(task_ids="is_api_available") }}', 'symbol': symbol},
    )

    store_prices = PythonOperator(
        task_id='store_prices',
        python_callable=_store_prices,
        op_kwargs={'stock': '{{ ti.xcom_pull(task_ids="get_stock_prices") }}'},
    )

    format_prices = DockerOperator(
        task_id='format_prices',
        image='airflow/stock-app',
        container_name='format_prices',
        api_version='auto',
        auto_remove='success',
        docker_url='tcp://host.docker.internal:2376',
        network_mode='container:spark-master',
        tty=True,
        xcom_all=False,
        mount_tmp_dir=False,
        environment={
            'SPARK_APPLICATION_ARGS': '{{ ti.xcom_pull(task_ids="store_prices") }}',
        },
    )

    get_formatted_csv = PythonOperator(
        task_id='get_formatted_csv',
        python_callable=_get_formatted_csv,
        op_kwargs={
            'path': '{{ ti.xcom_pull(task_ids="store_prices") }}',
        },
    )

    create_table = SQLExecuteQueryOperator(
            task_id='create_table',
            conn_id='postgres', # Note: it's just 'conn_id' here
            sql="""
                CREATE TABLE IF NOT EXISTS stock_market (
                    timestamp BIGINT,
                    close FLOAT,
                    high FLOAT,
                    low FLOAT,
                    open FLOAT,
                    volume BIGINT,
                    date DATE
                );
            """
        )

    load_to_dw = S3ToSqlOperator(
            task_id='load_to_dw',
            s3_bucket=BUCKET_NAME,
            s3_key="{{ ti.xcom_pull(task_ids='get_formatted_csv') }}",
            table='stock_market',
            column_list=['timestamp', 'close', 'high', 'low', 'open', 'volume', 'date'], # Explicitly map columns
            aws_conn_id='minio',
            sql_conn_id='postgres',
            parser=lambda f: pd.read_csv(f).values.tolist(), 
        )


    is_api_available() >> get_stock_prices >> store_prices >> format_prices >> get_formatted_csv >> create_table >> load_to_dw

stock_markets_dag = stock_market()