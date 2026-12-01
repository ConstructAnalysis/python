from handler_json import Handler
from handler_rabbit import RabbitMQHandler
import traceback

import os
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

# --- КОСТЫЛЬ ДЛЯ RENDER ---
class DummyHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-type", "text/plain")
        self.end_headers()
        self.wfile.write(b"RabbitMQ Consumer is running")

def run_dummy_server():
    # Render сам подставит нужный порт в переменную PORT
    port = int(os.environ.get("PORT", 10000))
    server = HTTPServer(("0.0.0.0", port), DummyHandler)
    print(f"📡 Запущен фейковый веб-сервер на порту {port} для Render")
    server.serve_forever()


threading.Thread(target=run_dummy_server, daemon=True).start()
# --------------------------

if __name__ == "__main__":
    # Путь к модели
    MODEL_PATH = "model/sales_model_pickle.pkl"

    handler = Handler(model_path=MODEL_PATH)

    # Создаем RabbitMQ обработчик
    rabbit_handler = RabbitMQHandler(handler)

    try:
        # Подключаемся
        rabbit_handler.connect()

        # Запускаем прослушивание
        rabbit_handler.start_consuming()

    except Exception as e:
        traceback.print_exc()
    finally:
        rabbit_handler.close()