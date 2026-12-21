import os, json
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from decimal import Decimal

STATION_TZ = ZoneInfo('America/New_York')
from shared.secrets import get_secret
from shared.dynamodb import get_table
from wx_api.anomaly import compute_anomalies, pressure_trend, condition_label, percentile_rank
from wx_api.baseline import blend_plan, blend, period_label
from wx_api.climate_context import live_context, daily_verdict, anomaly_headline
from shared.uhi import fetch_uhi
from wx_api.ml import comfort_score, rain_probability
from wx_api.nearby import nearby_route, _fetch_nearby_snapshot, network_variance
from wx_api.weatherkit import (
    fetch_tomorrow_forecast as _wk_fetch,
    fetch_attribution as _wk_attr,
    fetch_hourly_forecast as _wk_hourly,
)
from wx_api.alerts import fetch_active_alerts
from boto3.dynamodb.conditions import Key

READINGS_TABLE     = os.environ.get('READINGS_TABLE',     'wx-readings')
STATS_TABLE        = os.environ.get('STATS_TABLE',        'wx-daily-stats')
FORECASTS_TABLE    = os.environ.get('FORECASTS_TABLE',    'wx-forecasts')
ACCURACY_TABLE     = os.environ.get('ACCURACY_TABLE',     'wx-forecast-accuracy')
UHI_SEASONAL_TABLE = os.environ.get('UHI_SEASONAL_TABLE', 'wx-uhi-seasonal')
SUMMARIES_TABLE    = os.environ.get('SUMMARIES_TABLE',    'wx-daily-summaries')
RECORDS_TABLE      = os.environ.get('RECORDS_TABLE',      'wx-station-records')
CLIMATE_DOY_TABLE    = os.environ.get('CLIMATE_DOY_TABLE',    'wx-climate-doy')
CLIMATE_HOURLY_TABLE = os.environ.get('CLIMATE_HOURLY_TABLE', 'wx-climate-hourly')
MODELS_TABLE         = os.environ.get('MODELS_TABLE',         'wx-ml-models')
STATION_SECRET     = 'ambient-weather/station-config'

_MONTH_NAMES = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec']

CORS_HEADERS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET,OPTIONS",
    "Content-Type": "application/json",
}


def handler(event, context):
    try:
        return _route(event)
    except Exception as e:
        print(f"Unhandled API error: {e}")
        return _resp(500, {"error": "internal error"})


def _route(event):
    path = event.get('rawPath', '/')
    params = event.get('queryStringParameters') or {}

    if path == '/health':
        return _health()
    elif path == '/current':
        return _current()
    elif path == '/history':
        hours, err = _bounded_int(params, 'hours', 24, 1, 720)
        return err or _history(hours)
    elif path == '/rain-events':
        days, err = _bounded_int(params, 'days', 30, 1, 90)
        return err or _rain_events_route(days)
    elif path == '/daily-summaries':
        days, err = _bounded_int(params, 'days', 30, 1, 365)
        return err or _daily_summaries_route(days)
    elif path == '/nearby':
        try:
            station = get_secret(STATION_SECRET)
            station_id = station['mac_address']
            return _resp(200, nearby_route(station_id, _home_temp_f(station_id)))
        except Exception as e:
            print(f"Nearby route error: {e}")
            return _resp(500, {'error': 'nearby unavailable'})
    elif path == '/forecast':
        return _forecast_route()
    elif path == '/records':
        return _records_route()
    elif path == '/climate-context':
        return _climate_context_route()
    elif path == '/alerts':
        return _resp(200, {'alerts': fetch_active_alerts()})
    elif path == '/export':
        days, err = _bounded_int(params, 'days', 7, 1, 90)
        if err:
            return err
        fmt = (params.get('format') or 'json').lower()
        if fmt not in ('json', 'csv'):
            return _resp(400, {'error': 'format must be json or csv'})
        return _export_route(days, fmt)
    elif path == '/openapi.json':
        return _openapi_route()
    else:
        return _resp(404, {"error": "Not found"})


def _bounded_int(params, name, default, minimum, maximum):
    raw = params.get(name, default)
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return None, _resp(400, {'error': f'{name} must be an integer'})
    if value < minimum:
        return None, _resp(400, {'error': f'{name} must be >= {minimum}'})
    return min(value, maximum), None


def _home_temp_f(station_id: str):
    """
    Latest usable outdoor temp for the home station, or None.

    Only /nearby needs this. /current already has the reading in hand and
    passes it straight through, so this extra query never runs there.
    """
    try:
        result = get_table(READINGS_TABLE).query(
            KeyConditionExpression=Key('station_id').eq(station_id),
            ScanIndexForward=False,
            Limit=5,
        )
        for item in result.get('Items', []):
            temp = item.get('tempf')
            if temp is not None:
                return float(temp)
    except Exception as e:
        print(f"_home_temp_f failed (non-critical): {e}")
    return None


def _current():
    station = get_secret(STATION_SECRET)
    mac = station['mac_address']
    table = get_table(READINGS_TABLE)

    result = table.query(
        KeyConditionExpression=Key('station_id').eq(mac),
        ScanIndexForward=False,
        Limit=10,
    )
    items = result.get('Items', [])
    if not items:
        return _resp(503, {"error": "No data available"})

    floated = [_floatify(r) for r in items]
    recent = floated

    # Prefer: clean + has outdoor data → has outdoor data → latest
    reading = (
        next((r for r in floated if r.get('tempf') is not None and not r.get('quality_flag')), None)
        or next((r for r in floated if r.get('tempf') is not None), None)
        or floated[0]
    )

    now = datetime.now(timezone.utc)

    # Staleness: how old is the most recent reading?
    try:
        reading_ts   = datetime.fromisoformat(reading['timestamp'])
        if reading_ts.tzinfo is None:
            reading_ts = reading_ts.replace(tzinfo=timezone.utc)
        age_minutes  = (now - reading_ts).total_seconds() / 60
        data_stale   = age_minutes > 15
    except Exception:
        age_minutes  = None
        data_stale   = False

    local_now = now.astimezone(STATION_TZ)
    doy      = local_now.strftime("%m%d")        # e.g. "0413"
    doy_hour = f"{doy}-{local_now.hour:02d}"     # e.g. "0413-14"
    # Month baselines blend toward the adjacent month by day of month, so the
    # anomaly does not jump at midnight on the 1st (see wx_api/baseline.py).
    own_key, other_key, weight = blend_plan(local_now)
    stats_table = get_table(STATS_TABLE)
    stats_resp = stats_table.get_item(Key={'station_id': mac, 'month_hour': own_key})
    baseline = _floatify(stats_resp.get('Item', {}))
    if baseline and weight > 0:
        try:
            other_resp = stats_table.get_item(Key={'station_id': mac, 'month_hour': other_key})
            baseline = blend(baseline, _floatify(other_resp.get('Item', {})), weight)
        except Exception as e:
            print(f"Adjacent baseline fetch (non-fatal): {e}")

    anomalies = (compute_anomalies(reading, baseline, local_now.month, local_now.hour,
                                   period=period_label(local_now))
                 if baseline else {})
    trend     = pressure_trend(recent)
    label     = condition_label(reading)
    baseline_source = baseline.get('source', 'none') if baseline else 'none'

    # ML signals — run all independent I/O in parallel
    comfort  = comfort_score(reading, baseline, local_now.month)
    pct_rank = percentile_rank(reading, baseline, local_now.month) if baseline else None

    def _get_uhi():
        return fetch_uhi(reading['tempf']) if reading.get('tempf') is not None else {}

    def _get_wk():
        try:
            creds = get_secret('weatherkit/credentials')
        except Exception as e:
            print(f"WeatherKit creds load failed (non-critical): {e}")
            return None, None, None
        results = []
        for fetch in (_wk_fetch, _wk_attr, _wk_hourly):
            try:
                results.append(fetch(creds))
            except Exception as e:
                print(f"WeatherKit fetch failed (non-critical): {e}")
                results.append(None)
        return tuple(results)

    with ThreadPoolExecutor(max_workers=10) as ex:
        f_uhi            = ex.submit(_get_uhi)
        f_nearby         = ex.submit(_fetch_nearby_snapshot, mac)
        f_forecast       = ex.submit(_fetch_forecast, mac)
        f_seasonal       = ex.submit(_fetch_uhi_seasonal, mac)
        f_records        = ex.submit(_fetch_station_records, mac)
        f_summary        = ex.submit(_fetch_latest_summary, mac)
        f_wk             = ex.submit(_get_wk)
        f_climate_doy    = ex.submit(_fetch_climate_doy,    mac, doy)
        f_climate_hourly = ex.submit(_fetch_climate_hourly, mac, doy_hour)
        f_nws_alerts     = ex.submit(fetch_active_alerts)

    uhi                  = f_uhi.result()
    nearby               = f_nearby.result()
    forecast             = f_forecast.result()
    uhi_seasonal         = f_seasonal.result()
    station_records      = f_records.result()
    daily_summary        = f_summary.result()
    nws_tomorrow, wk_attribution, wk_hourly = f_wk.result()
    climate_doy_stats    = f_climate_doy.result()
    climate_hourly_stats = f_climate_hourly.result()
    nws_alerts           = f_nws_alerts.result()

    rain_prob = rain_probability(reading, recent, nearby)

    # Enrich the nearby snapshot with deltas and network-relative ratios.
    # Sigma is computed over the FULL snapshot, not the eight stations the
    # payload carries, so the yardstick uses every sample we actually have.
    nearby, nearby_variance = network_variance(reading.get('tempf'), nearby)

    # Climate context — live percentile + daily verdict
    climate_live     = live_context(reading, climate_hourly_stats, doy)
    today_high       = daily_summary.get("temp_high") if daily_summary else None
    today_low        = daily_summary.get("temp_low")  if daily_summary else None
    climate_verdict  = daily_verdict(today_high, today_low, climate_doy_stats, doy) if today_high else None
    climate_mode     = "daily" if climate_verdict else "live"
    climate_headline = anomaly_headline(climate_live, climate_verdict)

    climate_context = {
        "mode":     climate_mode,
        "headline": climate_headline,
        "metrics":  climate_live["metrics"] if climate_live else {},
        "verdict":  climate_verdict,
    }

    body = {
        **{k: v for k, v in reading.items() if k not in ('station_id', 'ttl')},
        "condition": label,
        "pressure_trend": trend,
        "anomalies": anomalies,
        "baseline_source": baseline_source,
        "baseline_sample_count": int(baseline.get('sample_count', 0)) if baseline else 0,
        "station":               station.get('label', 'Midtown Manhattan, New York'),
        "updated_at":            reading.get('timestamp'),
        "data_stale":            data_stale,
        "data_age_minutes":      round(age_minutes) if age_minutes is not None else None,
        "quality_flag":          reading.get('quality_flag'),
        "comfort":               comfort,
        "percentile_rank":       pct_rank,
        "climate_context":       climate_context,
        "rain_probability":      rain_prob,
        "forecast":              forecast,
        "uhi_seasonal_curve":    uhi_seasonal,
        "station_records":       station_records,
        "daily_summary":         daily_summary,
        "nws_tomorrow":          nws_tomorrow,
        "wk_attribution":        wk_attribution,
        "wk_hourly":             wk_hourly,
        "nearby_stations":       nearby[:8],
        "nearby_variance":       nearby_variance,
        "nws_alerts":            nws_alerts,
        **uhi,
    }
    return _resp(200, body)


def _history(hours: int):
    station = get_secret(STATION_SECRET)
    mac = station['mac_address']
    table = get_table(READINGS_TABLE)

    since = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()

    # Paginate through all results (DynamoDB query returns max 1MB per call)
    items = []
    kwargs = dict(
        KeyConditionExpression=Key('station_id').eq(mac) & Key('timestamp').gte(since),
        ScanIndexForward=True,
    )
    while True:
        result = table.query(**kwargs)
        items.extend(result.get('Items', []))
        last = result.get('LastEvaluatedKey')
        if not last:
            break
        kwargs['ExclusiveStartKey'] = last

    floated = [_floatify(r) for r in items]

    # Downsample for longer ranges to keep payload manageable
    # >7 days → daily averages, >24h → hourly averages, <=24h → raw (5-min)
    if hours > 168:
        floated = _downsample(floated, bucket_hours=24)
    elif hours > 24:
        floated = _downsample(floated, bucket_hours=1)

    # Attach per-slot baselines so the chart can draw the overlay
    floated = _attach_baselines(floated, mac)

    # Trim to the fields the chart consumes and round floats — the raw rows
    # carry unused sensor fields and full float precision that bloat the payload
    floated = _trim_history(floated)

    return _resp(200, {"readings": floated, "count": len(floated), "hours": hours})


# Fields the frontend chart (Chart.tsx + app.js today-context) actually reads,
# mapped to the number of decimals each is rounded to.
HISTORY_FIELD_DECIMALS = {
    'tempf':                     1,
    'humidity':                  1,
    'windspeedmph':              1,
    'windgustmph':               1,
    'uhi_delta':                 1,
    'hourlyrainin':              2,
    'baromrelin':                2,
    'baseline_tempf':            1,
    'baseline_std_tempf':        1,
    'baseline_humidity':         1,
    'baseline_std_humidity':     1,
    'baseline_windspeedmph':     1,
    'baseline_std_windspeedmph': 1,
    'baseline_baromrelin':       2,
    'baseline_std_baromrelin':   2,
}


def _trim_history(readings: list) -> list:
    """Keep only chart-consumed fields, rounded. Response shape is unchanged."""
    trimmed = []
    for r in readings:
        t = {'timestamp': r.get('timestamp')}
        for field, decimals in HISTORY_FIELD_DECIMALS.items():
            v = r.get(field)
            t[field] = round(v, decimals) if isinstance(v, (int, float)) else None
        trimmed.append(t)
    return trimmed


def _downsample(readings: list, bucket_hours: int) -> list:
    """Average readings into time buckets. Returns one point per bucket."""
    from collections import defaultdict
    NUMERIC = ['tempf', 'feelsLike', 'humidity', 'dewPoint', 'windspeedmph',
               'windgustmph', 'baromrelin', 'solarradiation', 'uv',
               'hourlyrainin', 'dailyrainin', 'uhi_delta']
    buckets = defaultdict(list)
    for r in readings:
        ts = r.get('timestamp', '')
        try:
            dt = datetime.fromisoformat(ts)
            # Floor to bucket boundary
            bucket_start = dt.replace(
                hour=(dt.hour // bucket_hours) * bucket_hours,
                minute=0, second=0, microsecond=0
            )
            buckets[bucket_start.isoformat()].append(r)
        except Exception:
            continue

    result = []
    for ts in sorted(buckets):
        group = buckets[ts]
        avg = {'timestamp': ts}
        for field in NUMERIC:
            vals = [r[field] for r in group if r.get(field) is not None]
            avg[field] = round(sum(vals) / len(vals), 2) if vals else None
        result.append(avg)
    return result


def _fetch_forecast(mac: str) -> dict | None:
    """Read the latest pre-computed analog forecast and running accuracy."""
    try:
        table = get_table(FORECASTS_TABLE)
        resp  = table.get_item(Key={'station_id': mac})
        item  = resp.get('Item')
        if not item:
            return None
        f = _floatify(item)

        # Load running forecast accuracy (non-critical)
        accuracy = None
        try:
            acc_table = get_table(ACCURACY_TABLE)
            acc_resp  = acc_table.get_item(Key={'station_id': mac, 'evaluated_at': 'running'})
            acc_item  = acc_resp.get('Item')
            if acc_item:
                a     = _floatify(acc_item)
                count = int(a.get('evaluation_count', 0))
                mae_1 = a.get('mae_1h_tempf')
                if mae_1 is not None and count >= 5:
                    accuracy = {
                        'mae_1h_tempf':     round(mae_1, 1),
                        'evaluation_count': count,
                    }
        except Exception as ae:
            print(f"Accuracy fetch (non-fatal): {ae}")

        return {
            'computed_at':      f.get('computed_at'),
            'confidence':       f.get('confidence'),
            'best_match_label': f.get('best_match_label'),
            'analogs_found':    f.get('analogs_found'),
            'hours':            f.get('forecast', []),
            'accuracy':         accuracy,
        }
    except Exception as e:
        print(f"Forecast fetch failed: {e}")
        return None


def _fetch_uhi_seasonal(mac: str) -> list | None:
    """Return list of 12 monthly UHI averages from wx-uhi-seasonal."""
    try:
        table = get_table(UHI_SEASONAL_TABLE)
        resp  = table.query(
            KeyConditionExpression=Key('station_id').eq(mac),
        )
        items = [_floatify(i) for i in resp.get('Items', [])]
        if not items:
            return None

        result = []
        for item in sorted(items, key=lambda x: x.get('month', '00')):
            m = int(item.get('month', 0))
            if 1 <= m <= 12:
                result.append({
                    'month':      m,
                    'month_name': _MONTH_NAMES[m - 1],
                    'avg_delta':  round(float(item['avg_delta']), 1) if item.get('avg_delta') is not None else None,
                    'sample_count': int(item.get('sample_count', 0)),
                })
        return result or None
    except Exception as e:
        print(f"UHI seasonal fetch (non-fatal): {e}")
        return None


def _attach_baselines(readings: list, mac: str) -> list:
    """Attach baseline_* values to each reading bucket for chart overlay."""
    if not readings:
        return readings

    BASELINE_FIELDS = ['tempf', 'humidity', 'windspeedmph', 'baromrelin']

    # Each reading blends its own month-hour baseline with the adjacent
    # month's (NY local time), matching the headline anomaly.
    plans: dict = {}
    for i, r in enumerate(readings):
        try:
            dt = datetime.fromisoformat(r.get('timestamp', ''))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            plans[i] = blend_plan(dt.astimezone(STATION_TZ))
        except Exception:
            pass

    if not plans:
        return readings

    # Batch-fetch baselines (DynamoDB batch_get_item, max 100 per request)
    dynamo = get_table(STATS_TABLE).meta.client
    needed = sorted({k for own, other, _w in plans.values() for k in (own, other)})
    all_keys = [{'station_id': mac, 'month_hour': mh} for mh in needed]
    baseline_cache: dict = {}

    for i in range(0, len(all_keys), 100):
        resp = dynamo.batch_get_item(
            RequestItems={STATS_TABLE: {'Keys': all_keys[i:i + 100]}}
        )
        for item in resp.get('Responses', {}).get(STATS_TABLE, []):
            f = _floatify(item)
            baseline_cache[f['month_hour']] = f

    # Attach blended baseline mean and std to each reading
    for idx, (own, other, weight) in plans.items():
        b = blend(baseline_cache.get(own, {}), baseline_cache.get(other), weight)
        for field in BASELINE_FIELDS:
            readings[idx][f'baseline_{field}']     = b.get(f'avg_{field}')
            readings[idx][f'baseline_std_{field}'] = b.get(f'std_{field}')

    return readings


def _fetch_station_records(mac: str) -> dict | None:
    """Scan all monthly records and return all-time extremes."""
    try:
        table = get_table(RECORDS_TABLE)
        resp  = table.query(KeyConditionExpression=Key('station_id').eq(mac))
        items = [_floatify(i) for i in resp.get('Items', [])]
        if not items:
            return None

        def _pick(items, field, best_fn, at_field):
            candidates = [(i[field], i.get(at_field)) for i in items if i.get(field) is not None]
            if not candidates:
                return None, None
            val, at = best_fn(candidates, key=lambda x: x[0])
            return val, at

        temp_high,      temp_high_at      = _pick(items, 'temp_high',      max, 'temp_high_at')
        temp_low,       temp_low_at       = _pick(items, 'temp_low',       min, 'temp_low_at')
        max_gust,       max_gust_at       = _pick(items, 'max_gust',       max, 'max_gust_at')
        max_rain_rate,  max_rain_rate_at  = _pick(items, 'max_rain_rate',  max, 'max_rain_rate_at')
        max_pressure,   max_pressure_at   = _pick(items, 'max_pressure',   max, 'max_pressure_at')
        min_pressure,   min_pressure_at   = _pick(items, 'min_pressure',   min, 'min_pressure_at')

        return {
            'temp_high':         temp_high,
            'temp_high_at':      temp_high_at,
            'temp_low':          temp_low,
            'temp_low_at':       temp_low_at,
            'max_gust':          max_gust,
            'max_gust_at':       max_gust_at,
            'max_rain_rate':     max_rain_rate,
            'max_rain_rate_at':  max_rain_rate_at,
            'max_pressure':      max_pressure,
            'max_pressure_at':   max_pressure_at,
            'min_pressure':      min_pressure,
            'min_pressure_at':   min_pressure_at,
            'scope':             'all-time',
        }
    except Exception as e:
        print(f"Records fetch (non-fatal): {e}")
        return None


def _fetch_latest_summary(mac: str) -> dict | None:
    """Fetch the most recent daily summary."""
    try:
        table = get_table(SUMMARIES_TABLE)
        resp  = table.query(
            KeyConditionExpression=Key('station_id').eq(mac),
            ScanIndexForward=False,
            Limit=1,
        )
        items = resp.get('Items', [])
        if not items:
            return None
        f = _floatify(items[0])
        return {k: v for k, v in f.items() if k not in ('station_id',)}
    except Exception as e:
        print(f"Daily summary fetch (non-fatal): {e}")
        return None


def _detect_rain_events(readings: list) -> list:
    """Detect discrete rain events from a chronological reading list."""
    events, in_rain, start, rates = [], False, None, []
    for r in readings:
        rate = float(r.get('hourlyrainin') or 0)
        if rate > 0.01:
            if not in_rain:
                in_rain, start, rates = True, r.get('timestamp', ''), []
            rates.append(rate)
        elif in_rain:
            in_rain = False
            if rates:
                events.append({
                    'start':        start,
                    'peak_rate':    round(max(rates), 2),
                    'duration_min': len(rates) * 5,
                    'total_in':     round(sum(rates) * 5 / 60, 3),
                })
            rates = []
    if in_rain and rates:
        events.append({
            'start':        start,
            'peak_rate':    round(max(rates), 2),
            'duration_min': len(rates) * 5,
            'total_in':     round(sum(rates) * 5 / 60, 3),
        })
    return events


def _rain_events_route(days: int) -> dict:
    """Scan the last N days of readings and return detected rain events."""
    try:
        station = get_secret(STATION_SECRET)
        mac     = station['mac_address']
        table   = get_table(READINGS_TABLE)
        since   = (datetime.now(timezone.utc) - timedelta(hours=days * 24)).isoformat()
        items, kwargs = [], dict(
            KeyConditionExpression=Key('station_id').eq(mac) & Key('timestamp').gte(since),
            ScanIndexForward=True,
        )
        while True:
            result = table.query(**kwargs)
            items.extend(result.get('Items', []))
            last = result.get('LastEvaluatedKey')
            if not last:
                break
            kwargs['ExclusiveStartKey'] = last

        readings = [_floatify(r) for r in items]
        events   = _detect_rain_events(readings)
        # Return newest first
        return _resp(200, {"events": list(reversed(events)), "days": days})
    except Exception as e:
        print(f"Rain events route error: {e}")
        return _resp(500, {"error": "rain events unavailable"})


def _daily_summaries_route(days: int) -> dict:
    """Return precomputed daily summaries for the last N days."""
    try:
        station = get_secret(STATION_SECRET)
        mac     = station['mac_address']
        table   = get_table(SUMMARIES_TABLE)
        since   = (datetime.now(timezone.utc) - timedelta(days=days)).date().isoformat()
        resp    = table.query(
            KeyConditionExpression=Key('station_id').eq(mac) & Key('date').gte(since),
            ScanIndexForward=True,
        )
        summaries = [
            {k: v for k, v in _floatify(item).items() if k != 'station_id'}
            for item in resp.get('Items', [])
        ]
        return _resp(200, {"summaries": summaries, "count": len(summaries)})
    except Exception as e:
        print(f"Daily summaries route error: {e}")
        return _resp(500, {"error": "daily summaries unavailable"})


def _floatify(obj):
    if isinstance(obj, dict):
        return {k: _floatify(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_floatify(v) for v in obj]
    if isinstance(obj, Decimal):
        return float(obj)
    return obj


def _fetch_climate_doy(mac: str, doy: str) -> dict | None:
    """Fetch NOAA per-DOY stats from wx-climate-doy."""
    try:
        table = get_table(CLIMATE_DOY_TABLE)
        resp  = table.get_item(Key={"station_id": mac, "doy": doy})
        item  = resp.get("Item")
        return _floatify(item) if item else None
    except Exception as e:
        print(f"Climate DOY fetch (non-fatal): {e}")
        return None


def _fetch_climate_hourly(mac: str, doy_hour: str) -> dict | None:
    """Fetch ERA5 per-DOY-hour stats from wx-climate-hourly."""
    try:
        table = get_table(CLIMATE_HOURLY_TABLE)
        resp  = table.get_item(Key={"station_id": mac, "doy_hour": doy_hour})
        item  = resp.get("Item")
        return _floatify(item) if item else None
    except Exception as e:
        print(f"Climate hourly fetch (non-fatal): {e}")
        return None


def _health():
    """Liveness + data freshness check for monitoring."""
    try:
        station = get_secret(STATION_SECRET)
        mac = station['mac_address']
        table = get_table(READINGS_TABLE)
        result = table.query(
            KeyConditionExpression=Key('station_id').eq(mac),
            ScanIndexForward=False,
            Limit=1,
        )
        items = result.get('Items', [])
        if not items:
            return _resp(503, {'ok': False, 'error': 'no_readings'})

        ts = datetime.fromisoformat(str(items[0]['timestamp']))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        age_min = (datetime.now(timezone.utc) - ts).total_seconds() / 60
        stale = age_min > 15
        return _resp(200 if not stale else 503, {
            'ok': not stale,
            'last_reading_at': items[0]['timestamp'],
            'data_age_minutes': round(age_min, 1),
            'poller_healthy': not stale,
            'models': {'rain_probability': _rain_model_metrics()},
        })
    except Exception as e:
        print(f"Health check failed: {e}")
        return _resp(503, {'ok': False, 'error': 'health unavailable'})


def _rain_model_metrics() -> dict | None:
    """Training metrics of the fitted rain model, for the docs page. None if unfitted."""
    try:
        item = get_table(MODELS_TABLE).get_item(Key={'model_id': 'rain_probability'}).get('Item')
        if not isinstance(item, dict):
            return None
        m = _floatify(item)
        return {
            'trained_at':       m.get('trained_at'),
            'training_samples': int(m.get('training_samples', 0)),
            'positive_samples': int(m.get('positive_samples', 0)),
            **{k: round(m[k], 3) for k in ('f1', 'recall', 'precision', 'accuracy') if m.get(k) is not None},
        }
    except Exception as e:
        print(f"Rain model metrics (non-fatal): {e}")
        return None


def _forecast_route():
    try:
        station = get_secret(STATION_SECRET)
        mac = station['mac_address']
        forecast = _fetch_forecast(mac)
        if forecast is None:
            return _resp(404, {'error': 'no forecast'})
        return _resp(200, forecast)
    except Exception as e:
        print(f"Forecast route error: {e}")
        return _resp(500, {'error': 'forecast unavailable'})


def _records_route():
    try:
        station = get_secret(STATION_SECRET)
        mac = station['mac_address']
        records = _fetch_station_records(mac)
        if records is None:
            return _resp(404, {'error': 'no records'})
        return _resp(200, records)
    except Exception as e:
        print(f"Records route error: {e}")
        return _resp(500, {'error': 'records unavailable'})


def _climate_context_route():
    try:
        station = get_secret(STATION_SECRET)
        mac = station['mac_address']
        table = get_table(READINGS_TABLE)
        result = table.query(
            KeyConditionExpression=Key('station_id').eq(mac),
            ScanIndexForward=False,
            Limit=1,
        )
        items = result.get('Items', [])
        if not items:
            return _resp(503, {'error': 'no data'})

        reading = _floatify(items[0])
        now = datetime.now(timezone.utc).astimezone(STATION_TZ)
        doy = now.strftime('%m%d')
        doy_hour = f"{doy}-{now.hour:02d}"

        daily_summary = _fetch_latest_summary(mac)
        climate_doy = _fetch_climate_doy(mac, doy)
        climate_hourly = _fetch_climate_hourly(mac, doy_hour)

        climate_live = live_context(reading, climate_hourly, doy)
        today_high = daily_summary.get('temp_high') if daily_summary else None
        today_low = daily_summary.get('temp_low') if daily_summary else None
        climate_verdict = daily_verdict(today_high, today_low, climate_doy, doy) if today_high else None
        climate_mode = 'daily' if climate_verdict else 'live'
        climate_headline = anomaly_headline(climate_live, climate_verdict)

        return _resp(200, {
            'mode': climate_mode,
            'headline': climate_headline,
            'metrics': climate_live['metrics'] if climate_live else {},
            'verdict': climate_verdict,
        })
    except Exception as e:
        print(f"Climate context route error: {e}")
        return _resp(500, {'error': 'climate context unavailable'})


def _export_route(days: int, fmt: str):
    """Export raw readings for the last N days (JSON or CSV)."""
    try:
        station = get_secret(STATION_SECRET)
        mac = station['mac_address']
        table = get_table(READINGS_TABLE)
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        items, kwargs = [], dict(
            KeyConditionExpression=Key('station_id').eq(mac) & Key('timestamp').gte(since),
            ScanIndexForward=True,
        )
        while True:
            result = table.query(**kwargs)
            items.extend(result.get('Items', []))
            last = result.get('LastEvaluatedKey')
            if not last:
                break
            kwargs['ExclusiveStartKey'] = last

        rows = [_floatify(r) for r in items]
        fields = ['timestamp', 'tempf', 'humidity', 'windspeedmph', 'windgustmph', 'winddir',
                  'baromrelin', 'hourlyrainin', 'dailyrainin', 'uv', 'solarradiation', 'uhi_delta']
        rows = [{k: row.get(k) for k in fields if k in row} for row in rows]

        if fmt == 'csv':
            import io, csv
            buf = io.StringIO()
            writer = csv.DictWriter(buf, fieldnames=fields, extrasaction='ignore')
            writer.writeheader()
            for row in rows:
                writer.writerow({k: row.get(k) for k in fields})
            return {
                'statusCode': 200,
                'headers': {
                    **CORS_HEADERS,
                    'Content-Type': 'text/csv; charset=utf-8',
                    'Content-Disposition': f'attachment; filename="wx-export-{days}d.csv"',
                },
                'body': buf.getvalue(),
            }

        return _resp(200, {'readings': rows, 'count': len(rows), 'days': days})
    except Exception as e:
        print(f"Export route error: {e}")
        return _resp(500, {'error': 'export unavailable'})


def _openapi_route():
    spec = {
        'openapi': '3.0.3',
        'info': {
            'title': 'wx.jamestannahill.com API',
            'version': '1.0.0',
            'description': 'Public read-only weather API for Midtown Manhattan PWS KNYNEWYO2140.',
        },
        'servers': [{'url': 'https://api.wx.jamestannahill.com'}],
        'paths': {
            '/health': {'get': {'summary': 'Health, data freshness and rain model training metrics'}},
            '/current': {'get': {'summary': 'Latest reading with ML signals'}},
            '/history': {'get': {'summary': 'Historical readings', 'parameters': [{'name': 'hours', 'in': 'query', 'schema': {'type': 'integer', 'default': 24}}]}},
            '/rain-events': {'get': {'summary': 'Parsed rain events'}},
            '/daily-summaries': {'get': {'summary': 'Daily prose summaries'}},
            '/nearby': {'get': {'summary': 'Nearby PWS snapshot with per-station and network-level temperature variance ratios'}},
            '/forecast': {'get': {'summary': 'Analog forecast'}},
            '/records': {'get': {'summary': 'Station records'}},
            '/climate-context': {'get': {'summary': 'NOAA/ERA5 climate context'}},
            '/alerts': {'get': {'summary': 'Active NWS alerts'}},
            '/export': {'get': {'summary': 'Bulk export (json or csv)'}},
        },
    }
    return _resp(200, spec)


def _resp(status: int, body: dict) -> dict:
    return {
        "statusCode": status,
        "headers": CORS_HEADERS,
        "body": json.dumps(body),
    }
