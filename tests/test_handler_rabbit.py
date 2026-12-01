import json
from unittest.mock import MagicMock

import pytest

from handler_rabbit import RabbitMQHandler


def make_rabbit(handler_mock=None):
    return RabbitMQHandler(handler_mock or MagicMock())


def fake_pika_connect(mocker):
    connection = MagicMock()
    channel = MagicMock()
    connection.channel.return_value = channel
    mocker.patch("handler_rabbit.pika.BlockingConnection", return_value=connection)
    return connection, channel


# __init__

def test_init_defaults(monkeypatch):
    for var in ("RABBITMQ_HOST", "RABBITMQ_PORT", "RABBITMQ_USER", "RABBITMQ_PASS"):
        monkeypatch.delenv(var, raising=False)
    r = make_rabbit()
    assert r.rabbitmq_host == "rabbitmq"
    assert r.rabbitmq_port == 5672


def test_init_env_overrides(monkeypatch):
    monkeypatch.setenv("RABBITMQ_HOST", "custom")
    monkeypatch.setenv("RABBITMQ_PORT", "1234")
    r = make_rabbit()
    assert r.rabbitmq_host == "custom"
    assert r.rabbitmq_port == 1234


# connect

def test_connect_declares_exchanges_and_queues(mocker):
    r = make_rabbit()
    _, ch = fake_pika_connect(mocker)
    assert r.connect() is True

    exchanges = [c.kwargs["exchange"] for c in ch.exchange_declare.call_args_list]
    assert "marketing.exchange" in exchanges
    assert "results.exchange" in exchanges

    # ТЕПЕРЬ ОЖИДАЕМ 4 ОЧЕРЕДИ, включая results.queue
    declared = {c.kwargs["queue"] for c in ch.queue_declare.call_args_list}
    assert declared == {"train_queue", "predict_queue", "analysis_queue", "results.queue"}

    # Проверяем биндинги (добавились биндинги для results.queue)
    bound = {(c.kwargs["queue"], c.kwargs["routing_key"])
             for c in ch.queue_bind.call_args_list}
    assert bound == {
        ("train_queue", "train.key"),
        ("predict_queue", "predict.key"),
        ("analysis_queue", "analysis.key"),
        ("results.queue", "analysis.result.key"),
        ("results.queue", "predict.result.key"),
    }


def test_connect_retries_then_succeeds(mocker):
    import pika
    r = make_rabbit()
    r.retry_delay = 0
    conn = MagicMock(); conn.channel.return_value = MagicMock()
    mocker.patch(
        "handler_rabbit.pika.BlockingConnection",
        side_effect=[pika.exceptions.AMQPConnectionError, conn],
    )
    assert r.connect() is True


def test_connect_gives_up_after_max_retries(mocker):
    import pika
    r = make_rabbit()
    r.retry_delay = 0
    r.max_retries = 3
    mocker.patch(
        "handler_rabbit.pika.BlockingConnection",
        side_effect=pika.exceptions.AMQPConnectionError,
    )
    with pytest.raises(pika.exceptions.AMQPConnectionError):
        r.connect()


# process_message

def test_process_message_predict_publishes_and_acks():
    handler_mock = MagicMock()
    handler_mock.process_request.return_value = {
        "request_id": "r1", "action": "PREDICTION", "status": "SUCCESS"
    }
    r = make_rabbit(handler_mock)
    r.channel = MagicMock()

    body = json.dumps({"request_id": "r1", "action": "PREDICT"}).encode()
    method = MagicMock(routing_key="predict.key", delivery_tag=7)

    r.process_message(r.channel, method, MagicMock(), body)

    handler_mock.process_request.assert_called_once()
    r.channel.basic_ack.assert_called_once_with(delivery_tag=7)
    pub = r.channel.basic_publish.call_args
    assert pub.kwargs["exchange"] == "results.exchange"
    assert pub.kwargs["routing_key"] == "predict.result.key"


def test_process_message_train_does_not_publish():
    handler_mock = MagicMock()
    handler_mock.process_request.return_value = 0
    r = make_rabbit(handler_mock)
    r.channel = MagicMock()

    r.process_message(
        r.channel,
        MagicMock(routing_key="train.key", delivery_tag=1),
        MagicMock(),
        json.dumps({"action": "TRAIN"}).encode(),
    )
    r.channel.basic_publish.assert_not_called()
    r.channel.basic_ack.assert_called_once()


def test_process_message_error_publishes_to_analysis_result():
    handler_mock = MagicMock()
    handler_mock.process_request.side_effect = RuntimeError("boom")
    r = make_rabbit(handler_mock)
    r.channel = MagicMock()

    r.process_message(
        r.channel,
        MagicMock(routing_key="predict.key", delivery_tag=3),
        MagicMock(),
        json.dumps({"request_id": "r1"}).encode(),
    )
    pub = r.channel.basic_publish.call_args
    assert pub.kwargs["routing_key"] == "analysis.result.key"
    r.channel.basic_ack.assert_called_once_with(delivery_tag=3)


# start_consuming / close

def test_start_consuming_subscribes_to_all_queues():
    r = make_rabbit()
    r.channel = MagicMock()
    r.channel.start_consuming.side_effect = KeyboardInterrupt

    r.start_consuming()

    r.channel.basic_qos.assert_called_once_with(prefetch_count=1)
    consumed = {c.kwargs["queue"] for c in r.channel.basic_consume.call_args_list}
    assert consumed == {"train_queue", "predict_queue", "analysis_queue"}


def test_close_when_open():
    r = make_rabbit()
    r.connection = MagicMock(is_open=True)
    r.close()
    r.connection.close.assert_called_once()


def test_close_when_already_closed():
    r = make_rabbit()
    r.connection = MagicMock(is_open=False)
    r.close()
    r.connection.close.assert_not_called()