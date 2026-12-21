import json
import time
import boto3

_CACHE_TTL_SECONDS = 15 * 60
_cache = {}


def get_secret(secret_name: str, region: str = "us-east-1") -> dict:
    cached = _cache.get(secret_name)
    now = time.time()
    if cached and now - cached[0] < _CACHE_TTL_SECONDS:
        return cached[1]
    client = boto3.client("secretsmanager", region_name=region)
    response = client.get_secret_value(SecretId=secret_name)
    value = json.loads(response["SecretString"])
    _cache[secret_name] = (now, value)
    return value
