<<<<<<< HEAD
# Pub/Sub → Dataflow Streaming Pipeline

This repository contains a complete end-to-end **streaming data pipeline** using:

- **Google Pub/Sub** (event ingestion)
- **Apache Beam**
- **Google Cloud Dataflow**
- **BigQuery** (sink)

It includes:
- A **Pub/Sub data generator** for streaming test data
- A **Dataflow streaming pipeline** to parse, validate, and load data into BigQuery

---

## 📁 Project Structure

 .
├── main.py # Apache Beam / Dataflow streaming pipeline
├── data_generator.py # Pub/Sub streaming data generator
├── requirements.txt
├── README.md
└── .gitignore


---

## 🧾 Data Format

Messages published to Pub/Sub are UTF-8 encoded CSV strings:

id,factor,code,time,name


Example:

1234,2.75,ABC,2025-01-31T12:45:22.123Z,ALPHA


---

## 🔧 Prerequisites

- Python 3.9+
- Google Cloud project with:
  - Pub/Sub topic created
  - BigQuery dataset created
  - Dataflow API enabled
- Authenticated locally with:
  ```bash
  gcloud auth application-default login

  📦 Install Dependencies
pip install -r requirements.txt

🔐 Environment Variables

Set the following environment variables before running:

export GCP_PROJECT_ID=model-arcadia-440702-q1
export PUBSUB_TOPIC=my-topic
export TEMP_LOCATION=gs://your-bucket/temp
export PUBLISH_INTERVAL=1

Variable	Description
GCP_PROJECT_ID	GCP project ID
PUBSUB_TOPIC	Pub/Sub topic name
TEMP_LOCATION	GCS temp location for Dataflow
PUBLISH_INTERVAL	Seconds between published messages
🚀 Run the Data Generator

Starts streaming test data into Pub/Sub:

python data_generator.py

🚀 Run the Dataflow Pipeline

Launches a streaming Dataflow job:

python main.py


BigQuery table will be created automatically if it doesn’t exist.

📊 Observability

Logs are sent to Cloud Logging

Beam Metrics included:

successful_records

failed_records

processed_bytes

You can view them in the Dataflow Job Metrics UI.

🧪 Testing Tips

Stop the generator with CTRL+C

To test failure metrics, modify the generator to emit malformed records

Scale throughput by lowering PUBLISH_INTERVAL

🛡️ Security Notes

No credentials or secrets are committed

Uses Application Default Credentials (ADC)

All infrastructure values are environment-based.
=======
# Data-flow-streaming-pipeline
>>>>>>> 51ae6919b447e41862054235e86fe801a8bc2633
