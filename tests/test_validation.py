import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'lambdas'))

from wx_poller.validation import validate_reading


def test_validate_reading_rejects_implausible_midtown_extremes():
    cleaned, issues = validate_reading({
        'tempf': 120.0,
        'windspeedmph': 90.0,
        'windgustmph': 140.0,
        'humidity': 50.0,
    })
    assert cleaned['tempf'] is None
    assert cleaned['windspeedmph'] is None
    assert cleaned['windgustmph'] is None
    assert cleaned['humidity'] == 50.0
    assert len(issues) == 3


def test_validate_reading_keeps_known_station_records():
    cleaned, issues = validate_reading({
        'tempf': 106.0,
        'windgustmph': 76.0,
        'humidity': 40.0,
    })
    assert issues == []
    assert cleaned['tempf'] == 106.0
    assert cleaned['windgustmph'] == 76.0
