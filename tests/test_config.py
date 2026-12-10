from gridtelemetry import Settings


def test_defaults():
    s = Settings()
    assert s.bootstrap_servers == "localhost:9092"
    assert (s.topics.telemetry, s.topics.alerts, s.topics.ground_truth) == (
        "telemetry", "alerts", "ground-truth")


def test_from_env(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
    monkeypatch.setenv("TOPIC_ALERTS", "alerts-test")
    s = Settings.from_env()
    assert s.bootstrap_servers == "kafka:19092"
    assert s.topics.alerts == "alerts-test"
    assert s.topics.telemetry == "telemetry"
