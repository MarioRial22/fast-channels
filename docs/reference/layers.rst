Channel Layers
==============

.. module:: fast_channels.layers

Channel layer system for enabling communication between different parts of your application.

Registry Functions
------------------

.. autofunction:: fast_channels.layers.get_channel_layer

.. autofunction:: fast_channels.layers.register_channel_layer

.. autofunction:: fast_channels.layers.unregister_channel_layer

.. autofunction:: fast_channels.layers.has_layers

Registry Class
--------------

.. autoclass:: fast_channels.layers.ChannelLayerRegistry
   :members:
   :undoc-members:
   :show-inheritance:

Base Channel Layer
------------------

.. autoclass:: fast_channels.layers.BaseChannelLayer
   :members:
   :undoc-members:
   :show-inheritance:

In-Memory Channel Layer
-----------------------

.. autoclass:: fast_channels.layers.InMemoryChannelLayer
   :members:
   :undoc-members:
   :show-inheritance:

Redis Channel Layers
---------------------

.. module:: fast_channels.layers.redis

.. autoclass:: fast_channels.layers.redis.RedisChannelLayer
   :members:
   :undoc-members:
   :show-inheritance:

.. autoclass:: fast_channels.layers.redis.RedisPubSubChannelLayer
   :members:
   :undoc-members:
   :show-inheritance:

Message Serializers
-------------------

.. module:: fast_channels.layers.redis.serializers

Redis channel layers support multiple message serialization formats. The serializer
is specified using the ``serializer_format`` parameter when creating a channel layer.

Available Serializers
~~~~~~~~~~~~~~~~~~~~~

**json** - Standard JSON serialization (default: stdlib json module)
   - Human-readable text format
   - Supports basic Python types (dict, list, str, int, float, bool, None)
   - Cross-language compatible
   - No additional dependencies
   - Best for: Simple data structures, cross-language compatibility

**msgpack** - MessagePack binary serialization
   - Compact binary format
   - Fast serialization/deserialization
   - Smaller payload size than JSON
   - Requires: ``pip install msgpack``
   - Best for: High-throughput applications, production use

**jsonpickle** - Extended JSON with Python type preservation
   - Human-readable JSON format with type metadata
   - Supports complex Python objects (datetime, sets, custom classes, etc.)
   - Maintains type information for perfect round-trip serialization
   - Requires: ``pip install jsonpickle``
   - Security Warning: Can execute arbitrary code during deserialization - only use with trusted data
   - Best for: Development, debugging, applications needing rich type support

Usage Examples
~~~~~~~~~~~~~~

.. code-block:: python

    from fast_channels.layers.redis import RedisChannelLayer

    # Using default msgpack serializer
    layer = RedisChannelLayer(
        hosts=["redis://localhost:6379"],
    )

    # Using JSON serializer
    layer = RedisChannelLayer(
        hosts=["redis://localhost:6379"],
        serializer_format="json"
    )

    # Using jsonpickle for complex objects
    layer = RedisChannelLayer(
        hosts=["redis://localhost:6379"],
        serializer_format="jsonpickle"
    )

    # Example with jsonpickle handling datetime objects
    import datetime
    await layer.send("channel", {
        "type": "event",
        "timestamp": datetime.datetime.now(),
        "data": {"key": "value"}
    })

Serializer Classes
~~~~~~~~~~~~~~~~~~

.. autoclass:: fast_channels.layers.redis.serializers.BaseMessageSerializer
   :members:
   :undoc-members:
   :show-inheritance:

.. autoclass:: fast_channels.layers.redis.serializers.JSONSerializer
   :members:
   :undoc-members:
   :show-inheritance:

.. autoclass:: fast_channels.layers.redis.serializers.MsgPackSerializer
   :members:
   :undoc-members:
   :show-inheritance:

.. autoclass:: fast_channels.layers.redis.serializers.JsonPickleSerializer
   :members:
   :undoc-members:
   :show-inheritance:

Serializer Registry
~~~~~~~~~~~~~~~~~~~

.. autoclass:: fast_channels.layers.redis.serializers.SerializersRegistry
   :members:
   :undoc-members:
   :show-inheritance:
