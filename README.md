# Async Data Exporter 🚀

A highly scalable, containerized asynchronous data export service built with Node.js and PostgreSQL. This project demonstrates how to safely export massive datasets (10+ million rows) to CSV without blocking the main event loop or crashing due to Out-Of-Memory (OOM) errors.

## 🧠 Core Concepts Demonstrated
* **Asynchronous I/O:** Background worker processing that keeps the REST API highly responsive.
* **Data Streaming:** Leveraging Node.js Streams to pipe data directly from the database to the filesystem.
* **Backpressure Handling:** Using PostgreSQL Cursors (`pg-cursor`) to fetch data in small chunks, pacing the reader to match the writer's speed.
* **Strict Memory Constraints:** The application runs securely under a strict **150MB** Docker memory limit, proving the efficiency of the streaming architecture.
* **Resumable & Compressed Downloads:** Supports `Accept-Ranges: bytes` for interrupted downloads and on-the-fly Gzip compression.

## 🛠 Tech Stack
* **Backend:** Node.js, Express
* **Database:** PostgreSQL 15
* **Infrastructure:** Docker & Docker Compose
* **Libraries:** `pg`, `pg-cursor`, `csv-stringify`

## 🚀 How to Run Locally

1. **Clone the repository:**
   ```bash
   git clone [https://github.com/your-username/async-data-exporter.git](https://github.com/your-username/async-data-exporter.git)
   cd async-data-exporter