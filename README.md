# Real-Time Signal Monitor

A modular, concurrent Python application that simulates real-time sensor readings, streams them over TCP as newline-delimited JSON, filters noise using an $O(1)$ moving average filter, detects threshold anomalies, persists results in SQLite, and visualizes the signal with Matplotlib.

## Architecture

```mermaid
flowchart LR
    SIM["SensorSimulator<br/>(Producer Thread)"] -->|"Newline-delimited JSON<br/>over TCP"| SRV["TCPServer<br/>(Network Thread)"]
    SRV -->|"Bounded queue.Queue"| PROC["SignalProcessor<br/>(Consumer Thread)"]
    PROC -->|"O(1) Update"| FILT["MovingAverageFilter"]
    PROC -->|"Threshold Check"| ALERT["AlertDetector"]
    PROC -->|"Parameterised SQL"| DB["SignalDatabase<br/>(SQLite)"]
    DB -->|"Fetch Readings & Alerts"| VIS["Matplotlib Visualizer<br/>(GUI / PNG Fallback)"]
```

## Project Structure

```text
Real-Time Signal Monitor/
├── main.py                        # CLI entry point and thread orchestration
├── requirements.txt               # External dependencies (matplotlib)
├── README.md                      # Project documentation
├── .gitignore                     # Git ignore rules
├── src/
│   ├── __init__.py
│   ├── models.py                  # SensorReading, ProcessedReading, Alert & JSON validation
│   ├── sensor_simulator.py        # Configurable sensor generator with noise & anomalies
│   ├── network.py                 # TCPClient & TCPServer (newline-delimited JSON)
│   ├── signal_filter.py           # O(1) MovingAverageFilter using collections.deque
│   ├── alert_detector.py          # Upper/lower threshold anomaly detector
│   ├── database.py                # SQLite persistence with parameterised queries
│   ├── pipeline.py                # Producer-consumer SignalProcessor
│   └── visualizer.py              # Matplotlib plot with headless PNG fallback
└── tests/
    ├── __init__.py
    ├── test_models.py
    ├── test_signal_filter.py
    ├── test_alert_detector.py
    ├── test_database.py
    └── test_pipeline_and_network.py
```

## Key Engineering Concepts

- **Moving Average Filter ($O(1)$ per sample)**:
  $$y[n] = \frac{1}{k} \sum_{i=0}^{k-1} x[n - i], \quad k = \min(n + 1, W)$$
  Implemented with a bounded `collections.deque` and a running sum so each new sample takes constant $O(1)$ time and $O(W)$ space.
- **Producer-Consumer Concurrency**:
  `TCPServer` (producer) and `SignalProcessor` (consumer) communicate through a bounded `queue.Queue`. If the queue fills up, `TCPServer` drops incoming readings with a warning instead of blocking indefinitely, and `threading.Event` coordinates clean shutdown.
- **SQLite Persistence**:
  Uses parameterised SQL queries (`?` placeholders) to prevent SQL injection and wraps `sqlite3.Error` in a custom `DatabaseError`.

## Setup & Usage

1. **Create and activate a virtual environment** (recommended):
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   ```

2. **Install dependencies**:
   ```powershell
   pip install -r requirements.txt
   ```

3. **Run the Streamlit Industrial Dashboard**:
   ```powershell
   streamlit run app.py
   ```
   > **Note**: Multiple browser tabs share the same app-wide `MonitorController` (`@st.cache_resource`). Do not run the CLI (`main.py`) and the Streamlit dashboard simultaneously on the same TCP port.

4. **Run the CLI application** (alternative to the dashboard):
   ```powershell
   python main.py --mode auto --duration 10 --interval 0.1 --window-size 5
   python main.py --mode manual
   python main.py --mode both
   ```
   Use `--no-gui` in headless environments to save `signal_plot.png` without opening a window.

5. **Run automated tests**:
   ```powershell
   python -m unittest discover -s tests -v
   ```
