"""Calendar boundaries and canonical ranking fingerprints."""
from calendar import monthrange
from datetime import date
import hashlib
import json


def start_exclusive(day):
    """Subtract three calendar months, clamping to the last day if needed."""
    year, month = divmod(day.year * 12 + day.month - 4, 12)
    return date(year, month + 1, min(day.day, monthrange(year, month + 1)[1]))


def digest(items):
    return hashlib.sha256(json.dumps(sorted(items.items())).encode()).hexdigest()
