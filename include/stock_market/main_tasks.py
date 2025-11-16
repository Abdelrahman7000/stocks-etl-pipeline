from airflow.hooks.base import BaseHook
import json
from minio import Minio
from io import BytesIO
from airflow.exceptions import AirflowNotFoundException
import datetime 

SYMBOL='AAPL'
STG_BUCKET='eodhd-bucket'

def _get_minio_client():
    '''
    Returns:
        Minio: An initialized MinIO client ready for bucket and object operations.
    '''
    minio = BaseHook.get_connection('minio')
    client = Minio(
        endpoint=minio.extra_dejson['endpoint_url'].split('//')[1],
        access_key=minio.login,
        secret_key=minio.password,
        secure=False
    )
    return client




