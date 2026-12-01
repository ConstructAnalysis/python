import pika
import json
import ssl
from typing import Dict, Any
from os import getenv
import time


def env_int(name: str, default: int) -> int:
    val = getenv(name)
    return int(val) if val is not None else default


def env_bool(name: str, default: bool) -> bool:
    val = getenv(name)
    if val is None:
        return default
    return val.lower() in ('true', '1', 'yes', 'y', 't', 'on')


class RabbitMQHandler:
    def __init__(self, handler_instance):
        self.handler = handler_instance

        # === Настройки подключения ===
        self.rabbitmq_host = getenv('RABBITMQ_HOST', 'rabbitmq')
        self.rabbitmq_port = env_int('RABBITMQ_PORT', 5672)
        self.rabbitmq_user = getenv('RABBITMQ_USERNAME', 'guest')
        self.rabbitmq_password = getenv('RABBITMQ_PASSWORD', 'guest')
        self.rabbitmq_vhost = getenv('RABBITMQ_VHOST', '/')

        # Автоматически включаем SSL
        self.use_ssl = env_bool('RABBITMQ_USE_SSL', self.rabbitmq_port == 5671)

        # Настройки для повторных попыток
        self.max_retries = env_int('RABBITMQ_MAX_RETRIES', 30)
        self.retry_delay = env_int('RABBITMQ_RETRY_DELAY', 2)

        # === Exchanges ===
        self.input_exchange = getenv('RABBITMQ_RATING_EXCHANGE', 'marketing.exchange')
        self.output_exchange = getenv('RABBITMQ_RESULT_EXCHANGE', 'results.exchange')

        # === Очереди ===
        self.output_queue = getenv('RABBITMQ_QUEUE_RESULTS', 'results.queue')

        # Очереди для входящих сообщений
        self.train_queue = getenv('RABBITMQ_QUEUE_TRAIN', 'train_queue')
        self.predict_queue = getenv('RABBITMQ_QUEUE_PREDICT', 'predict_queue')
        self.analysis_queue = getenv('RABBITMQ_QUEUE_ANALYSIS', 'analysis_queue')

        # === Routing Keys ===
        # Входящие
        self.train_key = getenv('RABBITMQ_ROUTING-KEY_TRAIN', 'train.key')
        self.predict_key = getenv('RABBITMQ_ROUTING-KEY_PREDICT', 'predict.key')
        self.analysis_key = getenv('RABBITMQ_ROUTING-KEY_ANALYSIS', 'analysis.key')

        # Исходящие
        self.result_analysis_key = getenv('RABBITMQ_RESULT-KEY_ANALYSIS', 'analysis.result.key')
        self.result_predict_key = getenv('RABBITMQ_RESULT-KEY_PREDICT', 'predict.result.key')

        # Маппинг входных routing keys к выходным
        self.output_key_mapping = {
            self.train_key: None,  # На train нет ответа
            self.predict_key: self.result_predict_key,
            self.analysis_key: self.result_analysis_key
        }

        # Очереди для каждого входящего routing key
        self.queues = {
            self.train_key: self.train_queue,
            self.predict_key: self.predict_queue,
            self.analysis_key: self.analysis_queue
        }

        self.connection = None
        self.channel = None

    def connect(self):
        for attempt in range(1, self.max_retries + 1):
            try:
                credentials = pika.PlainCredentials(self.rabbitmq_user, self.rabbitmq_password)

                parameters = pika.ConnectionParameters(
                    host=self.rabbitmq_host,
                    port=self.rabbitmq_port,
                    virtual_host=self.rabbitmq_vhost,
                    credentials=credentials,
                    heartbeat=600,
                    blocked_connection_timeout=300
                )

                # Включаем SSL
                if self.use_ssl:
                    context = ssl.create_default_context()
                    parameters.ssl_options = pika.SSLOptions(context)

                self.connection = pika.BlockingConnection(parameters)
                self.channel = self.connection.channel()

                # Создаем exchanges
                self.channel.exchange_declare(
                    exchange=self.input_exchange,
                    exchange_type='direct',
                    durable=True
                )

                self.channel.exchange_declare(
                    exchange=self.output_exchange,
                    exchange_type='direct',
                    durable=True
                )

                # Создаем очередь результатов
                self.channel.queue_declare(
                    queue=self.output_queue,
                    durable=True,
                    exclusive=False,
                    auto_delete=False
                )

                # Биндим очередь результатов к исходящим routing keys
                if self.result_analysis_key:
                    self.channel.queue_bind(
                        exchange=self.output_exchange,
                        queue=self.output_queue,
                        routing_key=self.result_analysis_key
                    )
                if self.result_predict_key:
                    self.channel.queue_bind(
                        exchange=self.output_exchange,
                        queue=self.output_queue,
                        routing_key=self.result_predict_key
                    )

                # Создаем входящие очереди и привязываем их
                for routing_key, queue_name in self.queues.items():
                    self.channel.queue_declare(
                        queue=queue_name,
                        durable=True,
                        exclusive=False,
                        auto_delete=False
                    )

                    self.channel.queue_bind(
                        exchange=self.input_exchange,
                        queue=queue_name,
                        routing_key=routing_key
                    )

                print(f"✅ Успешно подключено к RabbitMQ ({self.rabbitmq_host}:{self.rabbitmq_port})")
                return True

            except pika.exceptions.AMQPConnectionError as e:
                if attempt < self.max_retries:
                    print(f"⚠️ Попытка {attempt}/{self.max_retries} не удалась. Ждем {self.retry_delay} сек...")
                    time.sleep(self.retry_delay)
                else:
                    print("❌ Не удалось подключиться к RabbitMQ.")
                    raise
            except Exception as e:
                raise

    def process_message(self, channel, method, properties, body):
        req_id = None
        try:
            input_data_str = body.decode('utf-8')
            input_data_dict = json.loads(input_data_str)

            req_id = input_data_dict.get('request_id')
            routing_key = method.routing_key

            result = self.handler.process_request(input_data_dict)

            output_routing_key = self.output_key_mapping.get(routing_key)
            if output_routing_key:
                self.send_response(result, output_routing_key)

            channel.basic_ack(delivery_tag=method.delivery_tag)

        except Exception as e:
            print(f"❌ Ошибка при обработке сообщения: {e}")
            error_response = {
                "request_id": req_id,
                "action": "ERROR",
                "status": "ERROR"
            }
            # Отправляем ошибку в ключ анализа
            self.send_response(error_response, self.result_analysis_key)
            channel.basic_ack(delivery_tag=method.delivery_tag)

    def send_response(self, response_data: Dict[str, Any], routing_key: str):
        try:
            response_json = json.dumps(response_data, ensure_ascii=False, default=str)

            self.channel.basic_publish(
                exchange=self.output_exchange,
                routing_key=routing_key,
                body=response_json.encode('utf-8'),
                properties=pika.BasicProperties(
                    delivery_mode=2,
                    content_type='application/json'
                )
            )
            print(f"📤 Ответ отправлен в {routing_key}")

        except Exception as e:
            print(f"❌ Ошибка при отправке ответа: {e}")

    def start_consuming(self):
        self.channel.basic_qos(prefetch_count=1)

        for routing_key, queue_name in self.queues.items():
            self.channel.basic_consume(
                queue=queue_name,
                on_message_callback=self.process_message,
                auto_ack=False
            )
            print(f"👂 Слушаем очередь: {queue_name} (ключ: {routing_key})")

        try:
            self.channel.start_consuming()
        except KeyboardInterrupt:
            print("\n👋 Завершение работы...")
            self.close()

    def close(self):
        if self.connection and self.connection.is_open:
            self.connection.close()