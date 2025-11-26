import datetime
import json

import pytest
from fast_channels.layers.redis.serializers import (
    JSONSerializer,
    MsgPackSerializer,
    SerializerDoesNotExist,
    SerializersRegistry,
)

# jsonpickle is optional, so handle import gracefully
try:
    from fast_channels.layers.redis.serializers import JsonPickleSerializer

    JSONPICKLE_AVAILABLE = True
except ImportError:
    JSONPICKLE_AVAILABLE = False
    JsonPickleSerializer = None  # type: ignore[misc,assignment]


@pytest.fixture
def registry():
    return SerializersRegistry()


class OnlySerialize:
    def serialize(self, message):
        return message


class OnlyDeserialize:
    def deserialize(self, message):
        return message


def bad_serializer():
    pass


class NoopSerializer:
    def serialize(self, message):
        return message

    def deserialize(self, message):
        return message


@pytest.mark.parametrize(
    "serializer_class", (OnlyDeserialize, OnlySerialize, bad_serializer)
)
def test_refuse_to_register_bad_serializers(registry, serializer_class):
    with pytest.raises(AssertionError):
        registry.register_serializer("custom", serializer_class)


def test_raise_error_for_unregistered_serializer(registry):
    with pytest.raises(SerializerDoesNotExist):
        registry.get_serializer("unexistent")


def test_register_custom_serializer(registry):
    registry.register_serializer("custom", NoopSerializer)
    serializer = registry.get_serializer("custom")
    assert serializer.serialize("message") == "message"
    assert serializer.deserialize("message") == "message"


@pytest.mark.parametrize(
    "serializer_cls,expected",
    (
        (MsgPackSerializer, b"\x83\xa1a\xc3\xa1b\xc0\xa1c\x81\xa1d\x90"),
        (JSONSerializer, b'{"a": true, "b": null, "c": {"d": []}}'),
    ),
)
@pytest.mark.parametrize("prefix_length", (8, 12, 0, -1))
def test_serialize(serializer_cls, expected, prefix_length):
    """
    Test default serialization method
    """
    message = {"a": True, "b": None, "c": {"d": []}}
    serializer = serializer_cls(random_prefix_length=prefix_length)
    serialized = serializer.serialize(message)
    assert isinstance(serialized, bytes)
    if prefix_length > 0:
        assert serialized[prefix_length:] == expected
    else:
        assert serialized == expected


@pytest.mark.skipif(not JSONPICKLE_AVAILABLE, reason="jsonpickle not installed")
@pytest.mark.parametrize("prefix_length", (8, 12, 0, -1))
def test_serialize_jsonpickle(prefix_length):
    """
    Test jsonpickle serialization method with simple data
    """
    message = {"a": True, "b": None, "c": {"d": []}}
    serializer = JsonPickleSerializer(random_prefix_length=prefix_length)  # type: ignore[misc]
    serialized = serializer.serialize(message)
    assert isinstance(serialized, bytes)
    # JsonPickle output is JSON, so should be decodable as UTF-8
    if prefix_length > 0:
        json_part = serialized[prefix_length:].decode("utf-8")
    else:
        json_part = serialized.decode("utf-8")
    assert isinstance(json_part, str)
    # Should be valid JSON
    json.loads(json_part)


@pytest.mark.parametrize(
    "serializer_cls,value",
    (
        (MsgPackSerializer, b"\x83\xa1a\xc3\xa1b\xc0\xa1c\x81\xa1d\x90"),
        (JSONSerializer, b'{"a": true, "b": null, "c": {"d": []}}'),
    ),
)
@pytest.mark.parametrize(
    "prefix_length,prefix",
    (
        (8, b"Q\x0c\xbb?Q\xbc\xe3|"),
        (12, b"Q\x0c\xbb?Q\xbc\xe3|D\xfd9\x00"),
        (0, b""),
        (-1, b""),
    ),
)
def test_deserialize(serializer_cls, value, prefix_length, prefix):
    """
    Test default deserialization method
    """
    message = prefix + value
    serializer = serializer_cls(random_prefix_length=prefix_length)
    deserialized = serializer.deserialize(message)
    assert isinstance(deserialized, dict)
    assert deserialized == {"a": True, "b": None, "c": {"d": []}}


@pytest.mark.skipif(not JSONPICKLE_AVAILABLE, reason="jsonpickle not installed")
def test_deserialize_jsonpickle():
    """
    Test jsonpickle deserialization method
    """
    message = {"a": True, "b": None, "c": {"d": []}}
    serializer = JsonPickleSerializer()  # type: ignore[misc]
    serialized = serializer.serialize(message)
    deserialized = serializer.deserialize(serialized)
    assert isinstance(deserialized, dict)
    assert deserialized == message


@pytest.mark.parametrize(
    "serializer_cls,clear_value",
    (
        (MsgPackSerializer, b"\x83\xa1a\xc3\xa1b\xc0\xa1c\x81\xa1d\x90"),
        (JSONSerializer, b'{"a": true, "b": null, "c": {"d": []}}'),
    ),
)
def test_serialization_encrypted(serializer_cls, clear_value):
    """
    Test serialization rount-trip with encryption
    """
    message = {"a": True, "b": None, "c": {"d": []}}
    serializer = serializer_cls(
        symmetric_encryption_keys=["a-test-key"], random_prefix_length=4
    )
    serialized = serializer.serialize(message)
    assert isinstance(serialized, bytes)
    assert serialized[4:] != clear_value
    deserialized = serializer.deserialize(serialized)
    assert isinstance(deserialized, dict)
    assert deserialized == message


@pytest.mark.skipif(not JSONPICKLE_AVAILABLE, reason="jsonpickle not installed")
def test_serialization_encrypted_jsonpickle():
    """
    Test jsonpickle serialization round-trip with encryption
    """
    message = {"a": True, "b": None, "c": {"d": []}}
    serializer = JsonPickleSerializer(  # type: ignore[misc]
        symmetric_encryption_keys=["a-test-key"], random_prefix_length=4
    )
    serialized = serializer.serialize(message)
    assert isinstance(serialized, bytes)
    # Cannot check clear value because encryption changes it
    deserialized = serializer.deserialize(serialized)
    assert isinstance(deserialized, dict)
    assert deserialized == message


@pytest.mark.skipif(not JSONPICKLE_AVAILABLE, reason="jsonpickle not installed")
def test_jsonpickle_complex_objects():
    """
    Test jsonpickle with complex objects that standard JSON cannot handle
    """

    class CustomClass:
        def __init__(self, name, value):
            self.name = name
            self.value = value

        def __eq__(self, other):
            return (
                isinstance(other, CustomClass)
                and self.name == other.name
                and self.value == other.value
            )

        def __hash__(self):
            return hash((self.name, self.value))

    # Test with datetime
    now = datetime.datetime(2024, 1, 15, 10, 30, 45)
    message_with_datetime = {"timestamp": now, "data": "test"}

    serializer = JsonPickleSerializer()  # type: ignore[misc]
    serialized = serializer.serialize(message_with_datetime)
    deserialized = serializer.deserialize(serialized)
    assert deserialized["timestamp"] == now
    assert deserialized["data"] == "test"

    # Test with set
    message_with_set = {"items": {1, 2, 3}, "name": "test_set"}
    serialized = serializer.serialize(message_with_set)
    deserialized = serializer.deserialize(serialized)
    assert deserialized["items"] == {1, 2, 3}
    assert deserialized["name"] == "test_set"

    # Test with custom class - verify it can be serialized and the data is preserved
    # Note: Local classes may not round-trip perfectly without explicit handlers
    # but we can verify the data is preserved
    custom_obj = CustomClass("test", 42)
    message_with_custom = {"object": custom_obj, "type": "custom"}
    serialized = serializer.serialize(message_with_custom)
    deserialized = serializer.deserialize(serialized)
    # Verify the object data is present (may be dict or object depending on jsonpickle behavior)
    obj = deserialized["object"]
    if isinstance(obj, dict):
        # If deserialized as dict, verify the attributes are preserved
        assert obj.get("name") == "test" or (hasattr(obj, "name") and obj.name == "test")  # type: ignore[union-attr]
        assert obj.get("value") == 42 or (hasattr(obj, "value") and obj.value == 42)  # type: ignore[union-attr]
    else:
        # If deserialized as object, verify attributes
        assert obj.name == "test"  # type: ignore[union-attr]
        assert obj.value == 42  # type: ignore[union-attr]
    assert deserialized["type"] == "custom"


@pytest.mark.skipif(not JSONPICKLE_AVAILABLE, reason="jsonpickle not installed")
def test_jsonpickle_with_random_prefix():
    """
    Test jsonpickle serialization/deserialization with random prefix
    """
    message = {"test": "data", "number": 123}
    serializer = JsonPickleSerializer(random_prefix_length=8)  # type: ignore[misc]

    # Serialize multiple times to ensure random prefix changes
    serialized1 = serializer.serialize(message)
    serialized2 = serializer.serialize(message)

    # Prefixes should be different (random)
    assert serialized1[:8] != serialized2[:8]

    # But both should deserialize to the same message
    assert serializer.deserialize(serialized1) == message
    assert serializer.deserialize(serialized2) == message


@pytest.mark.skipif(not JSONPICKLE_AVAILABLE, reason="jsonpickle not installed")
def test_jsonpickle_handles_non_string_keys():
    """
    Test jsonpickle with non-string dictionary keys using keys=True option
    """
    message = {"data": {1: "one", 2: "two", 3: "three"}}
    serializer = JsonPickleSerializer()  # type: ignore[misc]

    serialized = serializer.serialize(message)
    deserialized = serializer.deserialize(serialized)

    # Should preserve integer keys
    assert deserialized["data"][1] == "one"
    assert deserialized["data"][2] == "two"
    assert deserialized["data"][3] == "three"
