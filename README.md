Сервис прогнозирования и анализа продаж по рекламным платформам. Приложение слушает очереди RabbitMQ, принимает JSON-запросы, обрабатывает их и публикует результат в выходной exchange (кроме запросов на дообучение).


Поддерживаются три типа запросов:


| Тип | Routing key | Что делает? | Публикует ответ |
| - | - | - | - |
| FULL\_ANALYSIS | analysis.key | Считает корреляцию Пирсона, готовит данные для графиков по каждой платформе и по всем данным суммарно | analysis.result.key |
| PREDICT | predict.key | Предсказывает объём продаж для заданной платформы и планируемых затрат через загруженный sklearn Pipeline | predict.result.key |
| TRAIN | train.key | Дообучает регрессор (SGDRegressor.partial\_fit) на переданных данных и сохраняет обновлённую модель | ответ не публикуется |


При любой ошибке в обработке сообщения сервис публикует ответ со status: "ERROR" в analysis.result.key и подтверждает (ack) сообщение, чтобы оно не зацикливалось в очереди.

Стек:

- Python 3.10

- pandas, numpy, scipy - обработка данных и расчёт корреляции

- scikit-learn 1.6.1 - модель (Pipeline: препроцессор + SGDRegressor), сериализация через pickle

- pika - клиент RabbitMQ

- pytest, pytest-mock, pytest-cov - тестирование


Архитектура:

main.py                - точка входа: загрузка модели, подключение к RabbitMQ, запуск consumer'а

handler\_json.py        - класс Handler: парсинг запросов, анализ, предсказание, дообучение

handler\_rabbit.py      - класс RabbitMQHandler: подключение, объявление exchange/queue, приём и публикация сообщений

model/

  sales\_model\_pickle.pkl - сериализованный sklearn Pipeline

tests/

  test\_handler\_json.py

  test\_handler\_rabbit.py

  test\_main.py

conftest.py            - общие фикстуры pytest

pytest.ini             - конфигурация pytest

requirements.txt       - runtime-зависимости

requirements-dev.txt   - зависимости для тестов



Модель. sklearn.pipeline.Pipeline с шагами:

- preprocessor - OneHotEncoder(handle\_unknown='ignore') для platform + масштабирование числовых признаков;

- regressor - SGDRegressor (поддерживает partial\_fit).


predict подаёт в пайплайн DataFrame с колонками platform и costs. train использует preprocessor.transform + regressor.partial\_fit, после чего сохраняет модель обратно по model\_path.



Инструкция по запуску:

1. Установить зависимости:


| pip install -r requirements.txt  pip install -r requirements-dev.txt  \# дополнительно, для проведения тестов |


2. Добавить сериализованную модель (по умолчанию model/sales\_model\_pickle.pkl, но можно изменить путь в [main.py](http://main.py) - MODEL\_PATH)

3. Запуск RabbitMQ. Сервис ожидает RabbitMQ с параметрами по умолчанию (rabbitmq:5672, guest/guest). Пример через Docker:


| docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3-management |


4. Параметры подключения настраиваются в переменных окружения

5. Запуск сервиса:


| python main.py |


Сервис при старте:

- загружает модель из model/sales\_model\_pickle.pkl;

- подключается к RabbitMQ с повторными попытками (до 30 раз с интервалом 2 секунды);

- объявляет exchanges marketing.exchange (входной) и results.exchange (выходной), очереди train\_queue, predict\_queue, analysis\_queue и биндит их к входящим routing key;

- запускает basic\_consume с prefetch\_count=1.


6. Запуск тестов (если нужно):


| pytest |


С отображением покрытия:


| pytest --cov=. --cov-report=term-missing |


Запуск отдельного файла/теста:


| pytest tests/test\_handler\_json.py pytest tests/test\_handler\_rabbit.py::test\_connect\_declares\_exchanges\_and\_queues |
| - |


Что проверяет test\_handler\_json.py:

- определение типа запроса (FULL\_ANALYSIS / PREDICT / TRAIN, fallback по ключам data / platform+planned\_costs, ошибка на неизвестном);

- загрузка данных из строки и из dict, парсинг дат, сортировка по month;

- корреляция Пирсона: None на коротком ряду, 1.0 на идеально линейном;

- подготовка данных для графиков (сортировка по costs, формат дат YYYY-MM-DD);

- контракт ответа анализа (ключи platforms\_analysis / all\_data\_analysis, набор visualization\_data);

- контракт ответа предсказания (тип float, конечность, округление до 2 знаков; совпадение с прямым вызовом model.predict; неизвестная платформа не роняет запрос);

- отсутствие модели - ValueError с сообщением «Модель не загружена»;

- дообучение: возвращает 0, меняет coef\_ регрессора, не трогает оригинальный pickle, после train predict продолжает работать;

- диспетчеризация process\_request (dict и JSON-строка), возврат ERROR для неизвестного action и для битого JSON.


Что проверяет test\_handler\_rabbit.py:

- значения по умолчанию и переопределение через env (RABBITMQ\_HOST, RABBITMQ\_PORT);

- connect объявляет оба exchange, три очереди и корректные биндинги;

- повторные попытки подключения (retry\_delay, max\_retries) и итоговое исключение при исчерпании;

- process\_message: для predict.key публикует в results.exchange с predict.result.key и делает ack; для train.key ничего не публикует; при исключении в обработчике публикует ERROR в analysis.result.key и всё равно делает ack;

- start\_consuming выставляет prefetch\_count=1 и подписывается на все три очереди; KeyboardInterrupt приводит к close;

- close закрывает только открытое соединение.

Что поверяет test\_main.py:

- main.py создаёт Handler и RabbitMQHandler, вызывает connect / start\_consuming и в finally вызывает close;

- при исключении в connect сервис не пробрасывает ошибку наружу и всё равно закрывает соединение.
