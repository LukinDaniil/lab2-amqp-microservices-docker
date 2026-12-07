import json
import signal
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

from pika.exceptions import AMQPError

from messaging import (
    REQUESTS_QUEUE,
    connect,
    decode_json,
    equipment_fields,
    prepare_publisher,
    publish,
)


MAX_BODY_SIZE = 64 * 1024


class RequestHandler(BaseHTTPRequestHandler):
    timeout = 10

    def send_json(self, status, payload):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        if self.path.partition("?")[0] != "/requests":
            self.send_json(HTTPStatus.NOT_FOUND, {"error": "Маршрут не найден"})
            return

        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= MAX_BODY_SIZE:
                raise ValueError("Размер тела запроса должен быть от 1 до 65536 байт")
            body = self.rfile.read(length)
            if len(body) != length:
                raise ValueError("Тело запроса получено не полностью")
            fields = equipment_fields(decode_json(body))
        except ValueError as error:
            self.send_json(HTTPStatus.BAD_REQUEST, {"error": str(error)})
            return

        request = {"request_id": str(uuid4()), **fields}
        try:
            # У каждого обработчика своё соединение, поскольку Pika не делит его между потоками
            with connect() as connection:
                channel = connection.channel()
                prepare_publisher(channel, REQUESTS_QUEUE)
                publish(channel, REQUESTS_QUEUE, request)
        except (AMQPError, OSError) as error:
            self.log_error("Ошибка публикации заявки %s. %s", request["request_id"], error)
            self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Публикация заявки не подтверждена"})
            return

        self.send_json(HTTPStatus.ACCEPTED, {"request_id": request["request_id"]})


def main():
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    with ThreadingHTTPServer(("0.0.0.0", 8080), RequestHandler) as server:
        print("HTTP-шлюз запущен на порту 8080")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
