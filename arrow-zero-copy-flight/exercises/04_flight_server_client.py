"""
Упражнение 4: Flight Server и Client
=====================================

Цель: Запустить простой FlightServer, раздающий Arrow таблицу,
и FlightClient, который получает данные через DoGet.
Показать параллельный stream retrieval.

Запуск: python exercises/04_flight_server_client.py
"""

import pyarrow as pa
import pyarrow.flight as flight
import threading
import time


# ── FlightServer ─────────────────────────────────────────────────

class SampleFlightServer(flight.FlightServerBase):
    """Простой Flight-сервер с двумя таблицами."""

    def __init__(self, location="grpc://0.0.0.0:8815"):
        super().__init__(location)
        self._tables = {}
        self._load_sample_data()
        print(f"  FlightServer запущен на {location}")

    def _load_sample_data(self):
        """Создаём in-memory таблицы для раздачи."""
        # Таблица 1: пользователи
        self._tables["users"] = pa.table({
            "id": pa.array(list(range(10000)), type=pa.int64()),
            "name": pa.array([f"user_{i:05d}" for i in range(10000)], type=pa.string()),
            "score": pa.array([i * 0.1 for i in range(10000)], type=pa.float64()),
            "active": pa.array([i % 3 != 0 for i in range(10000)], type=pa.bool_()),
        })

        # Таблица 2: метрики
        self._tables["metrics"] = pa.table({
            "timestamp": pa.array(list(range(1700000000, 1700050000)), type=pa.int64()),
            "cpu": pa.array([50.0 + (i % 40) for i in range(50000)], type=pa.float64()),
            "memory_mb": pa.array([1024 + (i % 512) for i in range(50000)], type=pa.int64()),
        })

    def list_flights(self, context, criteria):
        """ListFlights — перечисление доступных таблиц."""
        for name, table in self._tables.items():
            descriptor = flight.FlightDescriptor.for_path(name)
            # FlightInfo описывает таблицу: schema, endpoints, размер
            endpoints = [flight.FlightEndpoint(name, [flight.Location.for_grpc_tcp("0.0.0.0", 8815)])]
            info = flight.FlightInfo(
                table.schema,
                descriptor,
                endpoints,
                total_records=table.num_rows,
                total_bytes=table.nbytes,
            )
            yield info

    def get_flight_info(self, context, descriptor):
        """GetFlightInfo — метаданные конкретной таблицы."""
        name = descriptor.path[0].decode()
        if name not in self._tables:
            raise flight.FlightUnavailableError(f"Table '{name}' not found")
        table = self._tables[name]
        endpoints = [flight.FlightEndpoint(name, [flight.Location.for_grpc_tcp("0.0.0.0", 8815)])]
        return flight.FlightInfo(
            table.schema,
            descriptor,
            endpoints,
            total_records=table.num_rows,
            total_bytes=table.nbytes,
        )

    def do_get(self, context, ticket):
        """DoGet — отправка данных клиенту как RecordBatch stream."""
        name = ticket.ticket.decode()
        if name not in self._tables:
            raise flight.FlightUnavailableError(f"Table '{name}' not found")
        table = self._tables[name]

        # Разбиваем на batch по 2500 строк для streaming
        batch_size = 2500
        batches = table.to_batches(max_chunksize=batch_size)
        return flight.RecordBatchStream(pa.Table.from_batches(batches, schema=table.schema))


# ── Демонстрации ─────────────────────────────────────────────────

def demo_list_flights(client):
    """Шаг 1: ListFlights — обнаружение доступных данных."""
    print("=" * 60)
    print("LIST FLIGHTS")
    print("=" * 60)

    for fi in client.list_flights():
        descriptor = fi.descriptor
        print(f"  Flight: {descriptor.path}")
        print(f"    Schema: {fi.schema}")
        print(f"    Rows:   {fi.total_records:,}")
        print(f"    Bytes:  {fi.total_bytes:,}")
        print(f"    Endpoints: {len(fi.endpoints)}")
        print()


def demo_get_flight_info(client):
    """Шаг 2: GetFlightInfo — метаданные конкретного flight."""
    print("=" * 60)
    print("GET FLIGHT INFO")
    print("=" * 60)

    descriptor = flight.FlightDescriptor.for_path("users")
    info = client.get_flight_info(descriptor)

    print(f"  Descriptor: {info.descriptor.path}")
    print(f"  Schema:")
    for field in info.schema:
        print(f"    {field.name}: {field.type}")
    print(f"  Total records: {info.total_records:,}")
    print(f"  Total bytes:   {info.total_bytes:,}")
    print()


def demo_do_get(client):
    """Шаг 3: DoGet — получение данных batch за batch."""
    print("=" * 60)
    print("DO GET — STREAMING READ")
    print("=" * 60)

    ticket = flight.Ticket("users")
    reader = client.do_get(ticket)

    t0 = time.perf_counter()
    batches = []
    for chunk in reader:
        batches.append(chunk.data)
        print(f"  Received batch: {chunk.data.num_rows} rows, {chunk.data.nbytes:,} bytes")

    elapsed = time.perf_counter() - t0
    table = pa.Table.from_batches(batches, schema=reader.schema)
    print(f"\n  Total: {table.num_rows:,} rows in {len(batches)} batches ({elapsed*1000:.1f} ms)")
    print(f"  First 3 rows:")
    for i in range(3):
        print(f"    [{i}] id={table.column('id')[i].as_py()}, "
              f"name={table.column('name')[i].as_py()}, "
              f"score={table.column('score')[i].as_py():.1f}")
    print()


def demo_parallel_retrieval(client):
    """Шаг 4: Параллельный retrieval двух таблиц."""
    print("=" * 60)
    print("PARALLEL RETRIEVAL")
    print("=" * 60)

    results = {}

    def fetch_table(name):
        t0 = time.perf_counter()
        ticket = flight.Ticket(name)
        reader = client.do_get(ticket)
        table = reader.read_all()
        elapsed = time.perf_counter() - t0
        results[name] = (table, elapsed)

    # Последовательное чтение
    t0 = time.perf_counter()
    fetch_table("users")
    fetch_table("metrics")
    sequential_time = time.perf_counter() - t0
    print(f"  Sequential:")
    for name, (table, elapsed) in results.items():
        print(f"    {name}: {table.num_rows:,} rows in {elapsed*1000:.1f} ms")
    print(f"    Total: {sequential_time*1000:.1f} ms")

    results.clear()

    # Параллельное чтение
    t0 = time.perf_counter()
    t1 = threading.Thread(target=fetch_table, args=("users",))
    t2 = threading.Thread(target=fetch_table, args=("metrics",))
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    parallel_time = time.perf_counter() - t0
    print(f"\n  Parallel:")
    for name, (table, elapsed) in results.items():
        print(f"    {name}: {table.num_rows:,} rows in {elapsed*1000:.1f} ms")
    print(f"    Total: {parallel_time*1000:.1f} ms")

    if sequential_time > 0:
        speedup = sequential_time / parallel_time if parallel_time > 0 else 0
        print(f"\n  Speedup: {speedup:.2f}x")
    print()


# ── Main ─────────────────────────────────────────────────────────

if __name__ == "__main__":
    print("=" * 60)
    print("FLIGHT SERVER + CLIENT DEMO")
    print("=" * 60)
    print()

    # Запускаем сервер в фоновом потоке
    server = SampleFlightServer("grpc://0.0.0.0:8815")
    server_thread = threading.Thread(target=server.serve, daemon=True)
    server_thread.start()
    time.sleep(0.5)  # Даём серверу запуститься

    # Создаём клиент
    client = flight.connect("grpc://0.0.0.0:8815")
    print(f"  FlightClient подключен к grpc://0.0.0.0:8815")
    print()

    try:
        demo_list_flights(client)
        demo_get_flight_info(client)
        demo_do_get(client)
        demo_parallel_retrieval(client)
    finally:
        server.shutdown()
        print("  FlightServer остановлен")

    print("\n✅ Flight демонстрация завершена!")
