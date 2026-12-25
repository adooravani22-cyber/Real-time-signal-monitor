"""TCP client and server for newline-delimited JSON sensor messages."""

from __future__ import annotations

import logging
import queue
import socket
import threading

from src.models import SensorReading, ValidationError

logger = logging.getLogger(__name__)


class TCPServer:
    """Receives newline-delimited JSON sensor readings over TCP and enqueues them."""

    def __init__(
        self,
        host: str,
        port: int,
        output_queue: queue.Queue[SensorReading],
        stop_event: threading.Event,
    ) -> None:
        self._host = host
        self._port = port
        self._output_queue = output_queue
        self._stop_event = stop_event
        self._server_socket: socket.socket | None = None
        self._bound_port: int = port
        self._client_threads: list[threading.Thread] = []
        self._threads_lock = threading.Lock()
        self._metrics_lock = threading.Lock()
        self.received_count: int = 0
        self.dropped_count: int = 0
        self.invalid_count: int = 0

    @property
    def port(self) -> int:
        """Return the actual bound port (useful when port=0 is passed in tests)."""
        return self._bound_port

    def start(self) -> None:
        """Bind and listen on the configured TCP address."""
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.bind((self._host, self._port))
        self._server_socket.listen(5)
        self._server_socket.settimeout(0.5)
        self._bound_port = int(self._server_socket.getsockname()[1])
        logger.info("TCPServer listening on %s:%d", self._host, self._bound_port)

    def serve_forever(self) -> None:
        """Accept client connections until stop_event is set."""
        if self._server_socket is None:
            raise RuntimeError("TCPServer.start() must be called before serve_forever().")

        while not self._stop_event.is_set():
            try:
                client_sock, addr = self._server_socket.accept()
            except socket.timeout:
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                logger.exception("Error accepting TCP connection.")
                continue

            logger.info("Accepted connection from %s:%d", addr[0], addr[1])
            client_thread = threading.Thread(
                target=self._handle_client,
                args=(client_sock,),
                name=f"TCPClientHandler-{addr[1]}",
                daemon=True,
            )
            client_thread.start()
            with self._threads_lock:
                self._client_threads.append(client_thread)

    def _handle_client(self, client_sock: socket.socket) -> None:
        """Read newline-delimited JSON messages from a single client socket."""
        buffer = ""
        client_sock.settimeout(0.5)
        try:
            with client_sock:
                while True:
                    try:
                        chunk = client_sock.recv(4096)
                    except socket.timeout:
                        continue
                    except OSError as exc:
                        logger.warning("Socket receive error: %s", exc)
                        break

                    if not chunk:
                        break

                    buffer += chunk.decode("utf-8", errors="replace")
                    while "\n" in buffer:
                        line, buffer = buffer.split("\n", 1)
                        line = line.strip()
                        if not line:
                            continue
                        self._process_line(line)
        finally:
            logger.info("Client disconnected.")

    def _process_line(self, line: str) -> None:
        """Validate one JSON line and push it to the bounded queue."""
        try:
            reading = SensorReading.from_json_line(line)
        except ValidationError as exc:
            with self._metrics_lock:
                self.invalid_count += 1
            logger.warning("Invalid message discarded: %s", exc)
            return

        with self._metrics_lock:
            self.received_count += 1

        try:
            self._output_queue.put(reading, timeout=0.1)
        except queue.Full:
            with self._metrics_lock:
                self.dropped_count += 1
            logger.warning("Queue is full; dropped reading from %s", reading.sensor_id)

    def close(self, timeout: float = 2.0) -> None:
        """Close the listening socket and wait for active client handler threads."""
        if self._server_socket is not None:
            try:
                self._server_socket.close()
            except OSError:
                pass
            self._server_socket = None

        with self._threads_lock:
            threads = list(self._client_threads)
            self._client_threads.clear()

        for thread in threads:
            thread.join(timeout=timeout)
            if thread.is_alive():
                logger.warning("Client handler thread %s did not finish within %.1fs.", thread.name, timeout)


class TCPClient:
    """Sends SensorReading objects over a TCP connection."""

    def __init__(self, host: str, port: int, timeout: float = 5.0) -> None:
        self._host = host
        self._port = port
        self._timeout = timeout
        self._socket: socket.socket | None = None

    def connect(self) -> None:
        """Open a TCP connection to the server."""
        self._socket = socket.create_connection((self._host, self._port), timeout=self._timeout)

    def send_reading(self, reading: SensorReading) -> None:
        """Serialize and send a single SensorReading."""
        if self._socket is None:
            raise RuntimeError("TCPClient is not connected.")
        payload = reading.to_json_line().encode("utf-8")
        self._socket.sendall(payload)

    def close(self) -> None:
        """Close the TCP connection."""
        if self._socket is not None:
            try:
                self._socket.close()
            except OSError:
                pass
            self._socket = None
