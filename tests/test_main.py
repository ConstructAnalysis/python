import runpy


def test_main_wires_and_closes(mocker):
    handler_cls = mocker.patch("handler_json.Handler")
    rabbit_cls = mocker.patch("handler_rabbit.RabbitMQHandler")
    rabbit_instance = rabbit_cls.return_value

    runpy.run_path("main.py", run_name="__main__")

    handler_cls.assert_called_once()
    rabbit_cls.assert_called_once_with(handler_cls.return_value)
    rabbit_instance.connect.assert_called_once()
    rabbit_instance.start_consuming.assert_called_once()
    rabbit_instance.close.assert_called_once()


def test_main_closes_on_connect_exception(mocker):
    mocker.patch("handler_json.Handler")
    rabbit_cls = mocker.patch("handler_rabbit.RabbitMQHandler")
    rabbit_instance = rabbit_cls.return_value
    rabbit_instance.connect.side_effect = RuntimeError("no rabbit")
    mocker.patch("traceback.print_exc")  # не засоряем вывод

    runpy.run_path("main.py", run_name="__main__")  # не должен пробрасывать

    rabbit_instance.close.assert_called_once()