def test_mqtt_disabled_without_broker(monkeypatch):
    monkeypatch.delenv("MQTT_BROKER", raising=False)
    from app.mqtt import start_mqtt
    assert start_mqtt(object(), None) is None
