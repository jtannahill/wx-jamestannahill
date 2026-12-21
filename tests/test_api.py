import sys, os, json
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'lambdas'))

from unittest.mock import patch, MagicMock
from decimal import Decimal

def _make_reading(tempf=61.3, timestamp="2026-04-07T14:35:00+00:00"):
    return {
        'station_id': 'AA:BB:CC',
        'timestamp': timestamp,
        'tempf': Decimal(str(tempf)),
        'feelsLike': Decimal('58.1'),
        'humidity': Decimal('52'),
        'dewPoint': Decimal('43.2'),
        'windspeedmph': Decimal('12.4'),
        'windgustmph': Decimal('18.1'),
        'winddir': Decimal('270'),
        'baromrelin': Decimal('29.92'),
        'solarradiation': Decimal('380'),
        'uv': Decimal('4'),
        'hourlyrainin': Decimal('0'),
        'dailyrainin': Decimal('0.12'),
    }

def test_current_endpoint_returns_200():
    from wx_api.handler import handler
    with patch('wx_api.handler.get_secret') as mock_secret, \
         patch('wx_api.handler.get_table') as mock_table_fn:
        mock_secret.return_value = {'mac_address': 'AA:BB:CC', 'label': 'Midtown Manhattan'}
        mock_table = MagicMock()
        mock_table_fn.return_value = mock_table
        mock_table.query.return_value = {'Items': [_make_reading()]}
        mock_table.get_item.return_value = {
            'Item': {
                'avg_tempf': Decimal('60'), 'avg_humidity': Decimal('55'),
                'avg_windspeedmph': Decimal('10'), 'avg_uv': Decimal('3'),
                'avg_feelsLike': Decimal('57'), 'avg_baromrelin': Decimal('29.90'),
                'sample_count': 100, 'source': 'station'
            }
        }
        event = {'rawPath': '/current', 'requestContext': {'http': {'method': 'GET'}}}
        result = handler(event, {})
    assert result['statusCode'] == 200
    body = json.loads(result['body'])
    assert 'tempf' in body
    assert 'anomalies' in body
    assert 'updated_at' in body
    assert 'wk_hourly' in body  # present even when WeatherKit is unavailable

def test_history_endpoint_returns_readings_array():
    from wx_api.handler import handler
    with patch('wx_api.handler.get_secret') as mock_secret, \
         patch('wx_api.handler.get_table') as mock_table_fn:
        mock_secret.return_value = {'mac_address': 'AA:BB:CC', 'label': 'Midtown Manhattan'}
        mock_table = MagicMock()
        mock_table_fn.return_value = mock_table
        mock_table.query.return_value = {'Items': [_make_reading(), _make_reading(tempf=62.0)]}
        mock_table.meta.client.batch_get_item.return_value = {'Responses': {'wx-daily-stats': []}}
        event = {
            'rawPath': '/history',
            'requestContext': {'http': {'method': 'GET'}},
            'queryStringParameters': {'hours': '24'},
        }
        result = handler(event, {})
    assert result['statusCode'] == 200
    body = json.loads(result['body'])
    assert 'readings' in body
    assert body['count'] == 2

    # Payload is trimmed to chart-consumed fields only, with rounded floats
    r0 = body['readings'][0]
    for kept in ('timestamp', 'tempf', 'humidity', 'windspeedmph',
                 'windgustmph', 'baromrelin', 'hourlyrainin', 'uhi_delta'):
        assert kept in r0, f"missing {kept}"
    for dropped in ('station_id', 'ttl', 'feelsLike', 'dewPoint', 'winddir',
                    'solarradiation', 'uv', 'dailyrainin'):
        assert dropped not in r0, f"should be trimmed: {dropped}"
    assert r0['tempf'] == 61.3
    assert r0['baromrelin'] == 29.92

def test_health_endpoint_returns_freshness():
    from wx_api.handler import handler
    from datetime import datetime, timezone
    fresh_ts = datetime.now(timezone.utc).isoformat()
    with patch('wx_api.handler.get_secret') as mock_secret, \
         patch('wx_api.handler.get_table') as mock_table_fn:
        mock_secret.return_value = {'mac_address': 'AA:BB:CC', 'label': 'Midtown Manhattan'}
        mock_table = MagicMock()
        mock_table_fn.return_value = mock_table
        mock_table.query.return_value = {'Items': [_make_reading(timestamp=fresh_ts)]}
        event = {'rawPath': '/health', 'requestContext': {'http': {'method': 'GET'}}}
        result = handler(event, {})
    assert result['statusCode'] == 200
    body = json.loads(result['body'])
    assert body['ok'] is True
    assert 'data_age_minutes' in body
    assert body['poller_healthy'] is True

def test_health_endpoint_reports_rain_model_metrics():
    from wx_api.handler import handler
    from datetime import datetime, timezone
    from decimal import Decimal
    fresh_ts = datetime.now(timezone.utc).isoformat()
    model_item = {
        'model_id': 'rain_probability', 'weights': [Decimal('0.1')], 'bias': Decimal('0'),
        'trained_at': '2026-10-18T03:01:37+00:00', 'training_samples': 24608,
        'positive_samples': 2621, 'f1': Decimal('0.48368286'), 'recall': Decimal('0.90194582'),
        'precision': Decimal('0.33044451'), 'accuracy': Decimal('0.7949041'),
    }
    with patch('wx_api.handler.get_secret') as mock_secret, \
         patch('wx_api.handler.get_table') as mock_table_fn:
        mock_secret.return_value = {'mac_address': 'AA:BB:CC', 'label': 'Midtown Manhattan'}
        mock_table = MagicMock()
        mock_table_fn.return_value = mock_table
        mock_table.query.return_value = {'Items': [_make_reading(timestamp=fresh_ts)]}
        mock_table.get_item.return_value = {'Item': model_item}
        event = {'rawPath': '/health', 'requestContext': {'http': {'method': 'GET'}}}
        result = handler(event, {})
    body = json.loads(result['body'])
    rain = body['models']['rain_probability']
    assert rain == {
        'trained_at': '2026-10-18T03:01:37+00:00', 'training_samples': 24608,
        'positive_samples': 2621, 'f1': 0.484, 'recall': 0.902,
        'precision': 0.33, 'accuracy': 0.795,
    }
    assert 'weights' not in rain

def test_health_endpoint_survives_missing_model():
    from wx_api.handler import handler
    from datetime import datetime, timezone
    fresh_ts = datetime.now(timezone.utc).isoformat()
    with patch('wx_api.handler.get_secret') as mock_secret, \
         patch('wx_api.handler.get_table') as mock_table_fn:
        mock_secret.return_value = {'mac_address': 'AA:BB:CC', 'label': 'Midtown Manhattan'}
        mock_table = MagicMock()
        mock_table_fn.return_value = mock_table
        mock_table.query.return_value = {'Items': [_make_reading(timestamp=fresh_ts)]}
        mock_table.get_item.return_value = {}
        event = {'rawPath': '/health', 'requestContext': {'http': {'method': 'GET'}}}
        result = handler(event, {})
    assert result['statusCode'] == 200
    assert json.loads(result['body'])['models']['rain_probability'] is None

def test_history_rejects_non_integer_hours():
    from wx_api.handler import handler
    event = {
        'rawPath': '/history',
        'requestContext': {'http': {'method': 'GET'}},
        'queryStringParameters': {'hours': 'foo'},
    }
    result = handler(event, {})
    assert result['statusCode'] == 400
    assert 'integer' in json.loads(result['body'])['error']

def test_unknown_route_returns_404():
    from wx_api.handler import handler
    event = {'rawPath': '/unknown', 'requestContext': {'http': {'method': 'GET'}}}
    with patch('wx_api.handler.get_secret'), patch('wx_api.handler.get_table'):
        result = handler(event, {})
    assert result['statusCode'] == 404

def test_nearby_route_returns_snapshot():
    from wx_api.handler import handler
    snapshot = {'stations': [], 'count': 0, 'snapshot_at': None,
                'temp_variance': {'count': 0, 'home_ratio': None}}
    with patch('wx_api.handler.get_secret') as mock_secret, \
         patch('wx_api.handler._home_temp_f', return_value=71.2) as mock_home_temp, \
         patch('wx_api.handler.nearby_route') as mock_nearby_route:
        mock_secret.return_value = {'mac_address': 'AA:BB:CC', 'label': 'Midtown Manhattan'}
        mock_nearby_route.return_value = snapshot
        event = {'rawPath': '/nearby', 'requestContext': {'http': {'method': 'GET'}}}
        result = handler(event, {})
    assert result['statusCode'] == 200
    body = json.loads(result['body'])
    assert 'stations' in body
    assert 'temp_variance' in body
    # The home reading is threaded through so /nearby can express each
    # neighbour as a departure from us, not just an absolute temperature.
    mock_home_temp.assert_called_once_with('AA:BB:CC')
    mock_nearby_route.assert_called_once_with('AA:BB:CC', 71.2)

def test_current_passes_nearby_to_rain_probability():
    from wx_api.handler import handler
    fake_nearby = [
        {'station_id': 'XX:YY:ZZ', 'neighborhood': 'Chelsea',
         'rain_rate_in_hr': 0.15, 'bearing_deg': 270, 'distance_mi': 1.2}
    ]
    with patch('wx_api.handler.get_secret') as mock_secret, \
         patch('wx_api.handler.get_table') as mock_table_fn, \
         patch('wx_api.handler._fetch_nearby_snapshot') as mock_nearby_snap:
        mock_secret.return_value = {'mac_address': 'AA:BB:CC', 'label': 'Midtown Manhattan'}
        mock_table = MagicMock()
        mock_table_fn.return_value = mock_table
        mock_table.query.return_value = {'Items': [_make_reading()]}
        mock_table.get_item.return_value = {
            'Item': {
                'avg_tempf': Decimal('60'), 'avg_humidity': Decimal('55'),
                'avg_windspeedmph': Decimal('10'), 'avg_uv': Decimal('3'),
                'avg_feelsLike': Decimal('57'), 'avg_baromrelin': Decimal('29.90'),
                'sample_count': 100, 'source': 'station'
            }
        }
        mock_nearby_snap.return_value = fake_nearby
        event = {'rawPath': '/current', 'requestContext': {'http': {'method': 'GET'}}}
        result = handler(event, {})
    assert result['statusCode'] == 200
    body = json.loads(result['body'])
    assert 'nearby_stations' in body
    mock_nearby_snap.assert_called_once_with('AA:BB:CC')
