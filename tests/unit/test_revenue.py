"""Revenue parsing, fixed currency rates and invalid values."""
import pytest

from arr_pipeline.processing.transformation_utils import parse_revenue


@pytest.mark.parametrize("raw, expected", [
    ("5.2B", 5_200_000_000),
    ("$5,200,000,000", 5_200_000_000),
    ("5.2 billion", 5_200_000_000),
    ("500M USD", 500_000_000),
    ("EUR 100M", 110_000_000),
    ("£244,094,488", 310_000_000),
    ("¥150000000", 1_000_000),
    ("$10M - $20M", 15_000_000),
    ("€10M – €20M", 16_500_000),
    ("USD 100.5", 101),
    ("0", 0),
])
def test_parse_revenue(raw, expected):
    result = parse_revenue(raw)
    assert result == expected
    assert isinstance(result, int)


@pytest.mark.parametrize("raw", [None, "", "NULL", "N/A", "NA", "Not disclosed", "NONE",
                                  "unknown", "-100M", "$10M - €20M", "10M - 20M - 30M"])
def test_invalid_revenue(raw):
    assert parse_revenue(raw) is None
