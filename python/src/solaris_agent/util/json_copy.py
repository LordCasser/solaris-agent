"""Deep copy of JSON values via encode/decode round trip."""

import json


def clone(value):
    """Return an independent copy of a JSON-compatible value."""
    return json.loads(json.dumps(value, ensure_ascii=False, allow_nan=False))
