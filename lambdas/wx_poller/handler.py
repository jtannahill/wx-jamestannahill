import os, json, time, math
import requests
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from boto3.dynamodb.conditions import Key
from shared.secrets import get_secret
from shared.dynamodb import get_table
from shared.uhi import fetch_uhi
from wx_poller.validation import validate_reading, detect_stuck
from wx_poller.nearby import fetch_nearby

STATION_TZ = ZoneInfo('America/New_York')

READINGS_TABLE     = os.environ.get('READINGS_TABLE', 'wx-readings')
STATS_TABLE        = os.environ.get('STATS_TABLE', 'wx-daily-stats')
UHI_SEASONAL_TABLE = os.environ.get('UHI_SEASONAL_TABLE', 'wx-uhi-seasonal')
NEARBY_TABLE       = os.environ.get('NEARBY_TABLE', 'wx-nearby-snapshots')
# Nearby refresh cadence. The v3/near + per-station flow costs ~21 WU calls
# per snapshot; 30 min keeps usage near 1,000 calls/day (free tier is 1,500).
NEARBY_REFRESH_MINUTES = int(os.environ.get('NEARBY_REFRESH_MINUTES', '30'))
STAT_FIELDS        = ['tempf', 'feelsLike', 'humidity', 'windspeedmph', 'baromrelin', 'uv']
STD_FIELDS         = ['tempf', 'humidity', 'windspeedmph', 'baromrelin']  # fields that need std dev for chart bands
MAX_SAMPLE_COUNT   = 8640  # 30 days × 288 readings/day


def handler(event, context):
    creds   = get_secret('ambient-weather/api-keys')
    station = get_secret('ambient-weather/station-config')
    mac     = station['mac_address']
    wu_key  = creds.get('wu_api_key', '')

    try:
        raw = fetch_reading(mac, creds['api_key'], creds['application_key'])
    except Exception as e:
        print(f"Ambient fetch failed for {mac}: {e}")
        raise
    if not raw:
        print("No reading returned from Ambient API")
        return

    # --- Validate ranges -------------------------------------------------------
    cleaned, issues = validate_reading(raw)
    if issues:
        print(f"Validation issues: {issues}")

    # --- Stuck sensor detection (query last 8 stored readings) -----------------
    try:
        recent = _fetch_recent(mac, n=8)  # oldest-first list of floatified readings
    except Exception as e:
        print(f"[poller] _fetch_recent failed (non-critical): {e}")
        recent = []
    quality_flag = None

    if detect_stuck(recent + [cleaned], field='tempf'):
        quality_flag = 'stuck'
        print(f"Stuck sensor detected for {mac} — skipping stats update")
    elif issues:
        quality_flag = 'range_error'

    # --- Fetch UHI delta (non-critical) ----------------------------------------
    uhi_delta = None
    if cleaned.get('tempf') is not None and quality_flag is None:
        uhi_data = fetch_uhi(float(cleaned['tempf']))
        if uhi_data.get('uhi_delta') is not None:
            uhi_delta = uhi_data['uhi_delta']

    # --- Write to DynamoDB (always store, even if flagged) ---------------------
    now = datetime.now(timezone.utc)
    observed_at = _reading_time(cleaned, now)
    _write_reading(mac, observed_at, cleaned, quality_flag=quality_flag, uhi_delta=uhi_delta)

    # --- Fetch and store nearby WU stations (non-critical) --------------------
    if quality_flag is None and wu_key:
        try:
            if _nearby_refresh_due(mac, now):
                nearby = fetch_nearby(wu_key, limit=20)
                if nearby:
                    _write_nearby_snapshot(mac, now, nearby)
        except Exception as e:
            print(f"[poller] nearby fetch/write failed (non-critical): {e}")

    # --- Update rolling stats only for clean outdoor readings -----------------
    if cleaned.get('tempf') is not None and quality_flag is None:
        month_hour = compute_month_hour(observed_at)
        update_rolling_stats(get_table(STATS_TABLE), mac, month_hour, cleaned)

        # Update UHI seasonal rolling average
        if uhi_delta is not None:
            local_obs = observed_at.astimezone(STATION_TZ)
            _update_uhi_seasonal(mac, str(local_obs.month).zfill(2), uhi_delta)

    flag_str = f" [quality_flag={quality_flag}]" if quality_flag else ""
    uhi_str  = f" [uhi_delta={uhi_delta}]" if uhi_delta is not None else ""
    print(f"Wrote reading for {mac} at {observed_at.isoformat()}{flag_str}{uhi_str}")


AMBIENT_RETRIES = 3


def fetch_reading(mac: str, api_key: str, application_key: str) -> dict | None:
    """Latest reading. Ambient allows one call a second per API key and the CWOP forwarder uses the
    same key, so a 429 waits and tries again rather than losing the poll. Transient network and 5xx
    failures are retried the same way."""
    last_error = None
    resp = None
    for attempt in range(AMBIENT_RETRIES + 1):
        try:
            resp = requests.get(
                f"https://api.ambientweather.net/v1/devices/{mac}",
                params={'apiKey': api_key, 'applicationKey': application_key, 'limit': 1},
                timeout=10,
            )
        except requests.RequestException as e:
            last_error = e
            if attempt == AMBIENT_RETRIES:
                raise RuntimeError(f"Ambient API request failed for device {mac}") from e
            time.sleep(1.5 * (attempt + 1))
            continue
        retryable = resp.status_code == 429 or resp.status_code >= 500
        if not retryable or attempt == AMBIENT_RETRIES:
            break
        time.sleep(_retry_wait(resp, attempt))
    if resp is None:
        raise RuntimeError(f"Ambient API request failed for device {mac}") from last_error
    if not resp.ok:
        # Not raise_for_status: its message is the request URL, keys included, and it lands in the logs.
        raise RuntimeError(f"Ambient API HTTP {resp.status_code} for device {mac}")
    readings = resp.json()
    return readings[0] if readings else None


def _reading_time(reading: dict, fallback: datetime) -> datetime:
    """Prefer the station observation time. Ambient reports dateutc as epoch milliseconds."""
    raw = reading.get('dateutc')
    if raw is None:
        return fallback
    try:
        observed = datetime.fromtimestamp(int(raw) / 1000, tz=timezone.utc)
    except (TypeError, ValueError, OSError, OverflowError):
        return fallback
    age = fallback - observed
    if age.total_seconds() < -600 or age.total_seconds() > 24 * 3600:
        return fallback
    return observed


def _retry_wait(resp, attempt: int) -> float:
    try:
        return min(float(resp.headers.get('Retry-After')), 5.0)
    except (TypeError, ValueError):
        return 1.5 * (attempt + 1)


def compute_month_hour(dt: datetime) -> str:
    local = dt.astimezone(STATION_TZ)
    return local.strftime('%m-%H')


def _fetch_recent(mac: str, n: int = 8) -> list:
    """Return the last N readings from DynamoDB, oldest-first, as plain dicts."""
    table = get_table(READINGS_TABLE)
    result = table.query(
        KeyConditionExpression=Key('station_id').eq(mac),
        ScanIndexForward=False,
        Limit=n,
    )
    items = result.get('Items', [])
    floated = []
    for item in reversed(items):  # oldest first
        floated.append({
            k: float(v) if hasattr(v, 'is_finite') else v
            for k, v in item.items()
        })
    return floated


def _write_reading(station_id: str, now: datetime, reading: dict,
                   quality_flag: str | None = None, uhi_delta: float | None = None):
    table = get_table(READINGS_TABLE)
    item = {
        'station_id':     station_id,
        'timestamp':      now.isoformat(),
        'tempf':          _decimal(reading.get('tempf')),
        'feelsLike':      _decimal(reading.get('feelsLike')),
        'humidity':       _decimal(reading.get('humidity')),
        'dewPoint':       _decimal(reading.get('dewPoint')),
        'windspeedmph':   _decimal(reading.get('windspeedmph')),
        'windgustmph':    _decimal(reading.get('windgustmph')),
        'winddir':        _decimal(reading.get('winddir')),
        'baromrelin':     _decimal(reading.get('baromrelin')),
        'solarradiation': _decimal(reading.get('solarradiation')),
        'uv':             _decimal(reading.get('uv')),
        'hourlyrainin':   _decimal(reading.get('hourlyrainin')),
        'dailyrainin':    _decimal(reading.get('dailyrainin')),
        'ttl':            int(time.time()) + (90 * 86400),
    }
    if quality_flag:
        item['quality_flag'] = quality_flag
    if uhi_delta is not None:
        item['uhi_delta'] = _decimal(uhi_delta)
    table.put_item(Item=item)


def update_rolling_stats(table, station_id: str, month_hour: str, reading: dict):
    resp  = table.get_item(Key={'station_id': station_id, 'month_hour': month_hour})
    item  = resp.get('Item', {})
    count = int(item.get('sample_count', 0))

    new_vals = {f: float(reading.get(f) or 0) for f in STAT_FIELDS}

    if count == 0:
        avg_vals  = {f'avg_{f}': new_vals[f] for f in STAT_FIELDS}
        var_vals  = {f'var_{f}': 0.0 for f in STD_FIELDS}
        std_vals  = {f'std_{f}': 0.0 for f in STD_FIELDS}
        new_count = 1
    elif count < MAX_SAMPLE_COUNT:
        avg_vals = {
            f'avg_{f}': (float(item.get(f'avg_{f}', 0)) * count + new_vals[f]) / (count + 1)
            for f in STAT_FIELDS
        }
        # Welford's online variance: new_var = (old_var*n + (x-old_mean)*(x-new_mean)) / (n+1)
        var_vals, std_vals = {}, {}
        for f in STD_FIELDS:
            old_avg = float(item.get(f'avg_{f}', 0))
            new_avg = avg_vals[f'avg_{f}']
            old_var = float(item.get(f'var_{f}', 0))
            new_var = max(0.0, (old_var * count + (new_vals[f] - old_avg) * (new_vals[f] - new_avg)) / (count + 1))
            var_vals[f'var_{f}'] = new_var
            std_vals[f'std_{f}'] = math.sqrt(new_var)
        new_count = count + 1
    else:
        alpha    = 1 / MAX_SAMPLE_COUNT
        avg_vals = {
            f'avg_{f}': alpha * new_vals[f] + (1 - alpha) * float(item.get(f'avg_{f}', 0))
            for f in STAT_FIELDS
        }
        # EMA variance: var_new = (1-α)*var_old + α*(x - mean_old)²
        var_vals, std_vals = {}, {}
        for f in STD_FIELDS:
            old_avg = float(item.get(f'avg_{f}', 0))
            old_var = float(item.get(f'var_{f}', 0))
            new_var = max(0.0, (1 - alpha) * old_var + alpha * (new_vals[f] - old_avg) ** 2)
            var_vals[f'var_{f}'] = new_var
            std_vals[f'std_{f}'] = math.sqrt(new_var)
        new_count = MAX_SAMPLE_COUNT

    table.put_item(Item={
        'station_id':   station_id,
        'month_hour':   month_hour,
        **{k: _decimal(v) for k, v in avg_vals.items()},
        **{k: _decimal(v) for k, v in var_vals.items()},
        **{k: _decimal(v) for k, v in std_vals.items()},
        'sample_count': new_count,
        'source':       'station',
    })


def _update_uhi_seasonal(station_id: str, month: str, delta: float):
    """Rolling average of UHI delta per calendar month (01–12)."""
    table = get_table(UHI_SEASONAL_TABLE)
    resp  = table.get_item(Key={'station_id': station_id, 'month': month})
    item  = resp.get('Item', {})
    count = int(item.get('sample_count', 0))

    if count == 0:
        new_avg = delta
    else:
        old_avg = float(item.get('avg_delta', 0))
        # Cap at 10,000 samples per month so very old data doesn't dominate forever
        eff = min(count, 10000)
        new_avg = (old_avg * eff + delta) / (eff + 1)

    table.put_item(Item={
        'station_id':   station_id,
        'month':        month,
        'avg_delta':    _decimal(new_avg),
        'sample_count': count + 1,
        'updated_at':   datetime.now(timezone.utc).isoformat(),
    })


def _nearby_refresh_due(station_id: str, now: datetime) -> bool:
    """True when the latest nearby snapshot is missing or older than the cadence."""
    try:
        table  = get_table(NEARBY_TABLE)
        result = table.query(
            KeyConditionExpression=Key('station_id').eq(station_id),
            ScanIndexForward=False,
            Limit=1,
        )
        items = result.get('Items', [])
        if not items:
            return True
        last = datetime.fromisoformat(str(items[0]['snapshot_at']))
        if last.tzinfo is None:
            last = last.replace(tzinfo=timezone.utc)
        age_min = (now - last).total_seconds() / 60
        # 1-minute slack so 5-minute poll jitter can't skip a whole cycle
        return age_min >= NEARBY_REFRESH_MINUTES - 1
    except Exception as e:
        print(f"[poller] nearby freshness check failed (refreshing anyway): {e}")
        return True


def _write_nearby_snapshot(station_id: str, now, nearby: list):
    """Write the latest nearby station snapshot to wx-nearby-snapshots."""
    import json as _json
    table = get_table(NEARBY_TABLE)
    table.put_item(Item={
        'station_id':    station_id,
        'snapshot_at':   now.isoformat(),
        'stations_json': _json.dumps(nearby),
        'station_count': len(nearby),
        'ttl':           int(time.time()) + (30 * 86400),
    })


def _decimal(val):
    if val is None:
        return None
    from decimal import Decimal
    return Decimal(str(val))
