from messaging import EQUIPMENT_QUEUE, connect, consume


def log_search(request):
    print(
        f"Получено задание на подбор по заявке {request['request_id']}, "
        f"оборудование {request['equipment_type']!r}, количество {request['quantity']}"
    )


def main():
    with connect() as connection:
        consume(connection.channel(), EQUIPMENT_QUEUE, log_search)


if __name__ == "__main__":
    main()
