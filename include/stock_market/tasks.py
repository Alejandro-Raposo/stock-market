from airflow.hooks.base import BaseHook
from minio import Minio
from io import BytesIO
from airflow.exceptions import AirflowNotFoundException
import json
import requests

BUCKET_NAME = 'stock-market'

def _get_minio_client():
    minio = BaseHook.get_connection('minio')
    # Removes 'http://' from the host to get just 'localhost:9000' or 'minio:9000'
    endpoint = minio.extra_dejson['endpoint_url'].split('//')[1]
    client = Minio(
        endpoint=endpoint,
        access_key=minio.login,
        secret_key=minio.password,
        secure=False,
    )
    return client

def _get_stock_prices(url, symbol):
    # The URL passed from the sensor already contains the symbol.
    # We just need to add the query parameters correctly.
    # Note: Use '&' to separate parameters, not another '?'
    full_url = f"{url}?metrics=high&interval=1d&range=1y"
    
    api = BaseHook.get_connection('stock_api')
    response = requests.get(full_url, headers=api.extra_dejson['headers'])
    data = response.json()
    
    # Defensive check to prevent 'NoneType' error
    result = data.get('chart', {}).get('result')
    if not result:
        raise ValueError(f"No data found for {symbol}. API response: {data}")
        
    return json.dumps(result[0])

def _store_prices(stock):
    client = _get_minio_client()
    if not client.bucket_exists(BUCKET_NAME):
        client.make_bucket(BUCKET_NAME)
    
    stock = json.loads(stock)
    symbol = stock['meta']['symbol']
    data = json.dumps(stock, ensure_ascii=False).encode('utf8')
    
    objw = client.put_object(
        bucket_name=BUCKET_NAME,
        object_name=f'{symbol}/prices.json',
        data=BytesIO(data),
        length=len(data),
        content_type='application/json'
    )
    return f'{objw.bucket_name}/{symbol}'

def _get_formatted_csv(path):
    client = _get_minio_client()
    # Path is 'stock-market/NVDA' -> we want 'NVDA/formatted_prices/'
    symbol = path.split('/')[1]
    prefix_name = f"{symbol}/formatted_prices/"
    
    objects = client.list_objects(BUCKET_NAME, prefix=prefix_name, recursive=True)
    for obj in objects:
        if obj.object_name.endswith('.csv'):
            return obj.object_name
            
    raise AirflowNotFoundException(f'The csv file in {prefix_name} does not exist')