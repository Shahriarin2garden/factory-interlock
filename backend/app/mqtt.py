"""Optional MQTT telemetry transport (bonus).

Enable by setting MQTT_BROKER (host). Optional: MQTT_PORT (default 1883), MQTT_TOPIC
(default factory/telemetry), MQTT_USERNAME, MQTT_PASSWORD.

Requires paho-mqtt (`pip install paho-mqtt`). If it is missing the transport is skipped with
a warning and the REST API keeps working. Messages are JSON objects shaped like the REST
telemetry payload; they are funnelled into the same `JunctionRuntime.ingest` path, so all
idempotency, ordering and safety rules apply unchanged.
"""
import asyncio
import json
import logging
import os

log = logging.getLogger("mqtt")


class MqttTransport:
    def __init__(self, client, task, queue):
        self._client, self._task, self._queue = client, task, queue

    def stop(self):
        try:
            self._client.loop_stop()
            self._client.disconnect()
        except Exception:
            pass
        self._task.cancel()


def start_mqtt(runtime, loop):
    """Start the MQTT consumer if configured. Returns an MqttTransport or None."""
    broker = os.getenv("MQTT_BROKER")
    if not broker:
        return None
    try:
        import paho.mqtt.client as mqtt
    except ImportError:
        log.warning("MQTT_BROKER is set but paho-mqtt is not installed; MQTT transport disabled")
        return None

    topic = os.getenv("MQTT_TOPIC", "factory/telemetry")
    queue: asyncio.Queue = asyncio.Queue(maxsize=1000)
    client = mqtt.Client()

    user = os.getenv("MQTT_USERNAME")
    if user:
        client.username_pw_set(user, os.getenv("MQTT_PASSWORD"))

    def on_connect(_client, _userdata, _flags, rc, _props=None):
        log.info("MQTT connected (rc=%s); subscribing to %s", rc, topic)
        client.subscribe(topic, qos=1)

    def enqueue(payload):
        try:
            queue.put_nowait(payload)
        except asyncio.QueueFull:
            log.warning("MQTT: queue full, dropping telemetry payload")

    def on_message(_client, _userdata, msg):
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except Exception:
            log.warning("MQTT: ignoring non-JSON payload")
            return
        loop.call_soon_threadsafe(enqueue, payload)

    client.on_connect, client.on_message = on_connect, on_message
    client.connect(broker, int(os.getenv("MQTT_PORT", "1883")), 60)
    client.loop_start()

    async def consume():
        while True:
            payload = await queue.get()
            jid = payload.get("junction_id")
            if not jid:
                log.warning("MQTT: payload missing junction_id, dropped")
                continue
            try:
                await runtime.ingest(jid, payload)
            except Exception:
                log.exception("MQTT: ingest failed for junction %s", jid)

    task = loop.create_task(consume())
    log.info("MQTT transport started on %s topic %s", broker, topic)
    return MqttTransport(client, task, queue)
