import os
import logging
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.metrics import Metrics
import google.cloud.logging

# ---------------------------------------------------
# Environment variables
# ---------------------------------------------------
PROJECT_ID = os.getenv("GCP_PROJECT_ID")
INPUT_TOPIC = os.getenv("PUBSUB_TOPIC")
TEMP_LOCATION = os.getenv("TEMP_LOCATION")

if not PROJECT_ID or not INPUT_TOPIC or not TEMP_LOCATION:
    raise RuntimeError(
        "GCP_PROJECT_ID, PUBSUB_TOPIC, and TEMP_LOCATION must be set"
    )

INPUT_TOPIC_PATH = f"projects/{PROJECT_ID}/topics/{INPUT_TOPIC}"

# ---------------------------------------------------
# Google Cloud Logging
# ---------------------------------------------------
logging_client = google.cloud.logging.Client()
logging_client.setup_logging()

logger = logging.getLogger("stream-pipeline-logger")
logger.setLevel(logging.INFO)

def log_pipeline_step(step, message, level="INFO"):
    if level == "INFO":
        logger.info(f"Step={step} | {message}")
    elif level == "WARNING":
        logger.warning(f"Step={step} | {message}")
    elif level == "ERROR":
        logger.error(f"Step={step} | {message}")

# ---------------------------------------------------
# Beam Options
# ---------------------------------------------------
beam_options = PipelineOptions(
    streaming=True,
    runner="DataflowRunner",
    project=PROJECT_ID,
    job_name="stream-dataflow-job",
    region="us-east1",
    temp_location=TEMP_LOCATION,
)

# ---------------------------------------------------
# DoFn for parsing & validation
# ---------------------------------------------------
class ParseDataFn(beam.DoFn):
    def __init__(self):
        self.success_count = Metrics.counter("main", "successful_records")
        self.failure_count = Metrics.counter("main", "failed_records")
        self.processed_bytes = Metrics.distribution("main", "processed_bytes")

    def process(self, element):
        try:
            element = element.decode("utf-8")
            fields = element.split(",")

            HEADERS = ["id", "factor", "code", "time", "name"]

            if len(fields) != len(HEADERS):
                self.failure_count.inc()
                log_pipeline_step("ParseData", f"Invalid record: {element}", "WARNING")
                return

            record = dict(zip(HEADERS, fields))

            if not record["id"] or not record["code"]:
                self.failure_count.inc()
                log_pipeline_step("ParseData", f"Missing required fields: {element}", "WARNING")
                return

            self.processed_bytes.update(len(element))
            self.success_count.inc()

            log_pipeline_step("ParseData", f"Processed record: {record}")
            yield record

        except Exception as e:
            self.failure_count.inc()
            log_pipeline_step("ParseData", f"Error: {e}", "ERROR")

# ---------------------------------------------------
# Pipeline
# ---------------------------------------------------
with beam.Pipeline(options=beam_options) as pipeline:
    (
        pipeline
        | "ReadFromPubSub" >> beam.io.ReadFromPubSub(topic=INPUT_TOPIC_PATH)
        | "ParseAndValidate" >> beam.ParDo(ParseDataFn())
        | "WriteToBigQuery" >> beam.io.WriteToBigQuery(
            table=f"{PROJECT_ID}.silver_dataset.streamTable",
            schema="id:STRING,factor:STRING,code:STRING,time:STRING,name:STRING",
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
        )
    )
    log_pipeline_step("Pipeline", "Pipeline execution completed")