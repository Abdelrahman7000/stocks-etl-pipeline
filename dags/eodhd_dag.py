from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from airflow.sensors.base import PokeReturnValue
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
# from airflow.providers.slack.notifications.slack_notifier import SlackNotifier
from astro import sql as aql
from astro.files import File
from astro.sql.table import Table, Metadata
from datetime import datetime

from include.stock_market.main_tasks import _get_minio_client,load_to_minio,SYMBOL
import json
from io import BytesIO
import requests


@dag(
    start_date=datetime(2023, 1, 1),
    schedule='@daily',
    catchup=False,
    tags=['EODHD']
)
def main_fn():
    
    @task.sensor(poke_interval=30, timeout=300, mode='poke')
    def is_api_available() -> PokeReturnValue:
        '''
        Returns:
            PokeReturnValue: An object containing:
                - `is_done` (bool): Indicates whether the API returned a successful response 
                (HTTP status 200 and a JSON array).
                - `xcom_value` (dict/list): The JSON response returned from the API, or the URL 
                used in the request if you prefer to store that instead.

        '''
        
        api = BaseHook.get_connection('eodhd_api')
        base = api.host.rstrip("/")
        endpoint = api.extra_dejson["endpoint"].lstrip("/")
        params = api.extra_dejson.get("params", {})
        headers = api.extra_dejson.get("headers", {})

        url = f"{base}/{endpoint}/{SYMBOL}"

        print(f"Calling URL: {url}")

        response = requests.get(url, params=params, headers=headers)

        # Indicate whether the API returned a successful response 
        is_done = response.status_code == 200 and isinstance(response.json(), list)
        return PokeReturnValue(
            is_done=is_done,
            xcom_value=response.json()    
        )
    
    @task
    def store_eodhd_data(json_data: dict):
        load_to_minio(json_data)

    res=is_api_available()
    store_eodhd_data(res)
main_fn()