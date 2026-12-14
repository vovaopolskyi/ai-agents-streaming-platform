from random import Random

import pytest

from streaming_platform.events import make_click_event, make_purchase_event, make_view_event
from streaming_platform.kafka.serialization import (
    deserialize_event,
    serialize_event,
    serialize_key,
)
from streaming_platform.validation import EventValidationError


@pytest.mark.parametrize("factory", [make_purchase_event, make_click_event, make_view_event])
def test_event_round_trip_serialization(factory):
    event = factory(Random(7))
    encoded = serialize_event(event)
    decoded = deserialize_event(encoded)

    assert decoded == event
    assert serialize_key(event) == str(event.user_id).encode("utf-8")


def test_serialization_is_byte_deterministic_regardless_of_dict_key_order():
    event = make_purchase_event(Random(11)).to_dict()
    reversed_dict = dict(reversed(list(event.items())))

    assert serialize_event(event) == serialize_event(reversed_dict)
    assert b": " not in serialize_event(event)


def test_serialization_and_deserialization_reject_invalid_inputs():
    with pytest.raises(EventValidationError, match="Missing required field"):
        serialize_event({"event_type": "purchase"})

    with pytest.raises(EventValidationError, match="user_id"):
        serialize_key({"user_id": True})

    with pytest.raises(EventValidationError, match="valid UTF-8"):
        deserialize_event(b"\xff\xfe")
