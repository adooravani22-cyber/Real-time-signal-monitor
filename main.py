"""Application entry point for the Real-Time Signal Monitor."""

from __future__ import annotations

import argparse
import logging
import queue
import threading
import time

from src.alert_detector import AlertDetector
from src.database import SignalDatabase
from src.manual_input import run_manual_input
from src.models import SensorReading
from src.network import TCPClient, TCPServer
from src.pipeline import SignalProcessor
from src.sensor_simulator import SensorSimulator
from src.visualizer import plot_signals


def parse_args() -> argparse.Namespace:
    """Parse command-line configuration arguments."""
    parser = argparse.ArgumentParser(description="Real-Time Signal Monitor")
    parser.add_argument(
        "--mode",
        choices=["auto", "manual", "both"],
        default="auto",
        help="Operating mode: auto, manual, or both (default: auto)",
    )
    parser.add_argument("--host", default="127.0.0.1", help="TCP server host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=9000, help="TCP server port (default: 9000)")
    parser.add_argument("--sensor-id", default="TEMP_01", help="Simulated sensor ID (default: TEMP_01)")
    parser.add_argument("--manual-sensor-id", default="MANUAL_01", help="Manual input sensor ID (default: MANUAL_01)")
    parser.add_argument("--interval", type=float, default=0.1, help="Sampling interval in seconds (default: 0.1)")
    parser.add_argument("--duration", type=float, default=5.0, help="Run duration in seconds (default: 5.0)")
    parser.add_argument("--window-size", type=int, default=5, help="Moving average window size (default: 5)")
    parser.add_argument("--lower-threshold", type=float, default=18.0, help="Lower alert threshold (default: 18.0)")
    parser.add_argument("--upper-threshold", type=float, default=32.0, help="Upper alert threshold (default: 32.0)")
    parser.add_argument("--queue-size", type=int, default=100, help="Bounded queue max size (default: 100)")
    parser.add_argument("--db-path", default="signal_monitor.db", help="SQLite database path")
    parser.add_argument("--plot-path", default="signal_plot.png", help="Output plot image path")
    parser.add_argument("--no-gui", action="store_true", help="Save plot without opening a GUI window")
    return parser.parse_args()


def main() -> None:
    """Run the end-to-end signal monitoring pipeline."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    args = parse_args()

    producer_stop_event = threading.Event()
    server_stop_event = threading.Event()
    processor_stop_event = threading.Event()
    reading_queue: queue.Queue[SensorReading] = queue.Queue(maxsize=args.queue_size)
    database = SignalDatabase(args.db_path)
    detector = AlertDetector(args.lower_threshold, args.upper_threshold)

    server = TCPServer(args.host, args.port, reading_queue, server_stop_event)
    server.start()

    processor = SignalProcessor(
        input_queue=reading_queue,
        database=database,
        alert_detector=detector,
        window_size=args.window_size,
        stop_event=processor_stop_event,
    )

    server_thread = threading.Thread(target=server.serve_forever, name="TCPServerThread", daemon=True)
    processor_thread = threading.Thread(target=processor.run, name="ProcessorThread", daemon=True)
    server_thread.start()
    processor_thread.start()

    auto_client: TCPClient | None = None
    manual_client: TCPClient | None = None
    sim_thread: threading.Thread | None = None

    try:
        if args.mode in ("auto", "both"):
            auto_client = TCPClient(args.host, server.port)
            auto_client.connect()
            simulator = SensorSimulator(
                sensor_id=args.sensor_id,
                sampling_interval=args.interval,
            )
            sim_thread = threading.Thread(
                target=simulator.stream_to_client,
                args=(auto_client, producer_stop_event),
                name="SimulatorThread",
                daemon=True,
            )
            sim_thread.start()

        if args.mode in ("manual", "both"):
            manual_client = TCPClient(args.host, server.port)
            manual_client.connect()
            run_manual_input(manual_client, producer_stop_event, sensor_id=args.manual_sensor_id)
        else:
            logging.info("Monitoring started for %.1f seconds. Press Ctrl+C to stop early.", args.duration)
            time.sleep(args.duration)
    except KeyboardInterrupt:
        logging.info("Interrupted by user. Shutting down...")
    finally:
        # 1. Stop new sensor production and wait for simulator thread
        producer_stop_event.set()
        if sim_thread is not None:
            sim_thread.join(timeout=2.0)
            if sim_thread.is_alive():
                logging.warning("SimulatorThread did not stop within timeout.")

        # 2. Close producer client connections so TCP handlers receive EOF
        if manual_client is not None:
            manual_client.close()
        if auto_client is not None:
            auto_client.close()

        # 3. Stop accepting new TCP connections and wait for server + client handlers
        server_stop_event.set()
        server.close(timeout=2.0)
        server_thread.join(timeout=2.0)
        if server_thread.is_alive():
            logging.warning("TCPServerThread did not stop within timeout.")

        # 4. Signal processor to drain remaining queued readings and exit
        processor_stop_event.set()
        processor_thread.join(timeout=5.0)
        if processor_thread.is_alive():
            logging.warning("ProcessorThread did not finish draining within timeout.")

        readings = database.fetch_readings()
        alerts = database.fetch_alerts()
        logging.info(
            "Summary: processed=%d, alerts=%d, dropped=%d, invalid=%d",
            processor.processed_count,
            len(alerts),
            server.dropped_count,
            server.invalid_count,
        )
        plot_signals(
            readings=readings,
            alerts=alerts,
            lower_threshold=args.lower_threshold,
            upper_threshold=args.upper_threshold,
            output_path=args.plot_path,
            show_gui=not args.no_gui,
        )
        database.close()


if __name__ == "__main__":
    main()
