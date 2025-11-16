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


def load_to_minio(json_data):
    '''
    Args: 
        json_data (dict): The data to be uploaded to MinIO.

    Returns:
        str: A string representing the location of the uploaded object.
    '''
    client = _get_minio_client()
    
    if not client.bucket_exists(STG_BUCKET):
        client.make_bucket(STG_BUCKET)

    today = datetime.date.today()
    data = json.dumps(json_data, ensure_ascii=False).encode('utf8')
    objw = client.put_object(
        bucket_name=STG_BUCKET,
        object_name=f'raw/{SYMBOL}/prices_{today}.json',
        data=BytesIO(data),
        length=len(data)
    )
    return f'{objw.bucket_name}/{SYMBOL}'

