"""
DAG de práctica (renderizado por Cookiecutter) que:
- Corre diariamente a las 08:00 hora de Uruguay (America/Montevideo).
- Lee un único archivo (CSV o JSON) desde el backend elegido (s3/azure/gcp/local).
- Buenas prácticas: manejo de errores, logging y XCom con metadatos.
"""

import os
from datetime import timedelta
import pendulum
from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.utils.log.logging_mixin import LoggingMixin

{%- if cookiecutter.ingest_format == "csv" %}
import csv
{%- else %}
import json
{%- endif %}

# ---------- Imports condicionales S3 ----------
{%- if cookiecutter.storage_backend == "s3" %}
import io
import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError, BotoCoreError
{%- if cookiecutter.ingest_format == "csv" %}
import pandas as pd
{%- endif %}
{%- endif %}

# ---------- Imports condicionales Azure ----------
{%- if cookiecutter.storage_backend == "azure" %}
import io
{%- if cookiecutter.ingest_format == "csv" %}
import pandas as pd
{%- endif %}
from azure.storage.blob import BlobServiceClient
from azure.core.exceptions import AzureError, ResourceNotFoundError
try:
    from azure.identity import DefaultAzureCredential
except Exception:
    DefaultAzureCredential = None
{%- endif %}

# ---------- Imports condicionales GCP ----------
{%- if cookiecutter.storage_backend == "gcp" %}
import io
{%- if cookiecutter.ingest_format == "csv" %}
import pandas as pd
{%- endif %}
from google.cloud import storage
from google.auth import exceptions as google_auth_exceptions
from google.api_core import exceptions as gapi_exceptions
import json as _json
{%- endif %}

# Logger global
logger = LoggingMixin().log

# Zona horaria
LOCAL_TZ = pendulum.timezone("America/Montevideo")

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="{{ cookiecutter.storage_backend }}_{{ cookiecutter.ingest_format }}_daily_read",
    description=(
        "Lee archivo {{ cookiecutter.ingest_format.upper() }} "
        "desde {{ cookiecutter.storage_backend.upper() }} diariamente a las 08:00 (America/Montevideo)"
    ),
    start_date=pendulum.datetime(2025, 1, 1, 8, 0, tz=LOCAL_TZ),
    schedule="0 8 * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    dagrun_timeout=timedelta(minutes=30),
    default_args=default_args,
    tags=["practice", "{{ cookiecutter.storage_backend }}", "{{ cookiecutter.ingest_format }}"],
) as dag:

    dag.doc_md = f"""
    ### DAG de Ingesta
    - **Frecuencia**: Diaria a las 08:00 (America/Montevideo)
    - **Formato**: {{ "{{ cookiecutter.ingest_format.upper() }}" }}
    - **Backend**: {{ "{{ cookiecutter.storage_backend.upper() }}" }}
    """

    # ========================== S3 ==========================
    {%- if cookiecutter.storage_backend == "s3" and cookiecutter.ingest_format == "csv" %}

    @task(task_id="read_csv_from_s3", execution_timeout=timedelta(minutes=5))
    def read_csv_from_s3():
        aws_region = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
        bucket = os.getenv("S3_BUCKET")
        key = os.getenv("S3_CSV_KEY")
        endpoint_url = os.getenv("AWS_S3_ENDPOINT_URL")  # opcional

        if not bucket or not key:
            raise AirflowException("Faltan S3_BUCKET o S3_CSV_KEY en el .env")

        config = BotoConfig(
            region_name=aws_region,
            retries={"max_attempts": 3, "mode": "standard"},
            signature_version="s3v4",
        )
        s3 = boto3.client("s3", endpoint_url=endpoint_url, config=config)

        try:
            obj = s3.get_object(Bucket=bucket, Key=key)
            body = obj["Body"].read()
            df = pd.read_csv(io.BytesIO(body))  # ajustar sep=";" si aplica
            rows, cols = df.shape
            size_bytes = obj.get("ContentLength", len(body))
            meta = {
                "s3_uri": f"s3://{bucket}/{key}",
                "rows": int(rows),
                "columns": list(df.columns),
                "size_bytes": int(size_bytes),
            }
            logger.info(f"CSV S3 procesado: {rows} filas, {len(df.columns)} columnas")
            return meta
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code")
            raise AirflowException(f"Error de S3 ({code}) al leer s3://{bucket}/{key}") from e
        except (BotoCoreError, Exception) as e:
            raise AirflowException(f"Fallo general al leer CSV desde S3: {e}") from e

    read_csv_from_s3()

    {%- elif cookiecutter.storage_backend == "s3" and cookiecutter.ingest_format == "json" %}

    @task(task_id="read_json_from_s3", execution_timeout=timedelta(minutes=5))
    def read_json_from_s3():
        aws_region = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
        bucket = os.getenv("S3_BUCKET")
        key = os.getenv("S3_JSON_KEY")
        endpoint_url = os.getenv("AWS_S3_ENDPOINT_URL")  # opcional

        if not bucket or not key:
            raise AirflowException("Faltan S3_BUCKET o S3_JSON_KEY en el .env")

        config = BotoConfig(
            region_name=aws_region,
            retries={"max_attempts": 3, "mode": "standard"},
            signature_version="s3v4",
        )
        s3 = boto3.client("s3", endpoint_url=endpoint_url, config=config)

        try:
            obj = s3.get_object(Bucket=bucket, Key=key)
            raw = obj["Body"].read()
            size_bytes = obj.get("ContentLength", len(raw))
            payload = json.loads(raw.decode("utf-8"))

            if isinstance(payload, list):
                elements = len(payload)
                keys = list(payload[0].keys()) if elements and isinstance(payload[0], dict) else []
            elif isinstance(payload, dict):
                elements = 1
                keys = list(payload.keys())
            else:
                raise AirflowException(f"JSON debe ser list o dict, recibido: {type(payload).__name__}")

            meta = {
                "s3_uri": f"s3://{bucket}/{key}",
                "elements": int(elements),
                "keys": keys,
                "size_bytes": int(size_bytes),
            }
            logger.info(f"JSON S3 procesado: {elements} elementos, {len(keys)} keys")
            return meta

        except json.JSONDecodeError as e:
            raise AirflowException(f"JSON mal formado: {e}")
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code")
            raise AirflowException(f"Error de S3 ({code}) al leer s3://{bucket}/{key}") from e
        except (BotoCoreError, Exception) as e:
            raise AirflowException(f"Fallo general al leer JSON desde S3: {e}") from e

    read_json_from_s3()

    # ========================== AZURE BLOB ==========================
    {%- elif cookiecutter.storage_backend == "azure" and cookiecutter.ingest_format == "csv" %}

    def _get_blob_service_client() -> "BlobServiceClient":
        conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
        if conn_str:
            return BlobServiceClient.from_connection_string(conn_str)

        account_url = os.getenv("AZURE_BLOB_ACCOUNT_URL")
        sas = os.getenv("AZURE_BLOB_SAS_TOKEN")
        use_default = os.getenv("AZURE_USE_DEFAULT_CREDENTIALS", "false").lower() == "true"

        if account_url and sas:
            return BlobServiceClient(account_url=account_url, credential=sas)

        if use_default and account_url and DefaultAzureCredential is not None:
            cred = DefaultAzureCredential(exclude_interactive_browser_credential=False)
            return BlobServiceClient(account_url=account_url, credential=cred)

        acct = os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
        key = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
        if acct and key:
            url = account_url or f"https://{acct}.blob.core.windows.net"
            return BlobServiceClient(account_url=url, credential=key)

        raise AirflowException(
            "No se encontraron credenciales válidas de Azure Blob. "
            "Usa CONNECTION_STRING, o ACCOUNT_URL+SAS, o ACCOUNT_URL con DefaultAzureCredential, "
            "o ACCOUNT_NAME+ACCOUNT_KEY."
        )

    @task(task_id="read_csv_from_azure", execution_timeout=timedelta(minutes=5))
    def read_csv_from_azure():
        container = os.getenv("AZURE_BLOB_CONTAINER")
        blob_name = os.getenv("AZURE_CSV_BLOB")
        if not container or not blob_name:
            raise AirflowException("Faltan AZURE_BLOB_CONTAINER o AZURE_CSV_BLOB en el .env")

        try:
            bsc = _get_blob_service_client()
            blob = bsc.get_blob_client(container=container, blob=blob_name)
            stream = blob.download_blob(max_concurrency=2)
            body = stream.readall()
            df = pd.read_csv(io.BytesIO(body))
            rows, cols = df.shape
            meta = {
                "azure_blob_uri": f"{blob.url}",
                "rows": int(rows),
                "columns": list(df.columns),
                "size_bytes": int(len(body)),
            }
            logger.info(f"CSV Azure procesado: {rows} filas, {len(df.columns)} columnas")
            return meta
        except ResourceNotFoundError:
            raise AirflowException(f"Blob no encontrado: {container}/{blob_name}")
        except AzureError as e:
            raise AirflowException(f"Error de Azure Blob: {e}") from e
        except Exception as e:
            raise AirflowException(f"Fallo general al leer CSV desde Azure: {e}") from e

    read_csv_from_azure()

    {%- elif cookiecutter.storage_backend == "azure" and cookiecutter.ingest_format == "json" %}

    def _get_blob_service_client() -> "BlobServiceClient":
        conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
        if conn_str:
            return BlobServiceClient.from_connection_string(conn_str)

        account_url = os.getenv("AZURE_BLOB_ACCOUNT_URL")
        sas = os.getenv("AZURE_BLOB_SAS_TOKEN")
        use_default = os.getenv("AZURE_USE_DEFAULT_CREDENTIALS", "false").lower() == "true"

        if account_url and sas:
            return BlobServiceClient(account_url=account_url, credential=sas)

        if use_default and account_url and DefaultAzureCredential is not None:
            cred = DefaultAzureCredential(exclude_interactive_browser_credential=False)
            return BlobServiceClient(account_url=account_url, credential=cred)

        acct = os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
        key = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
        if acct and key:
            url = account_url or f"https://{acct}.blob.core.windows.net"
            return BlobServiceClient(account_url=url, credential=key)

        raise AirflowException(
            "No se encontraron credenciales válidas de Azure Blob. "
            "Usa CONNECTION_STRING, o ACCOUNT_URL+SAS, o ACCOUNT_URL con DefaultAzureCredential, "
            "o ACCOUNT_NAME+ACCOUNT_KEY."
        )

    @task(task_id="read_json_from_azure", execution_timeout=timedelta(minutes=5))
    def read_json_from_azure():
        container = os.getenv("AZURE_BLOB_CONTAINER")
        blob_name = os.getenv("AZURE_JSON_BLOB")
        if not container or not blob_name:
            raise AirflowException("Faltan AZURE_BLOB_CONTAINER o AZURE_JSON_BLOB en el .env")

        try:
            bsc = _get_blob_service_client()
            blob = bsc.get_blob_client(container=container, blob=blob_name)
            stream = blob.download_blob(max_concurrency=2)
            raw = stream.readall()
            payload = json.loads(raw.decode("utf-8"))

            if isinstance(payload, list):
                elements = len(payload)
                keys = list(payload[0].keys()) if elements and isinstance(payload[0], dict) else []
            elif isinstance(payload, dict):
                elements = 1
                keys = list(payload.keys())
            else:
                raise AirflowException(f"JSON debe ser list o dict, recibido: {type(payload).__name__}")

            meta = {
                "azure_blob_uri": f"{blob.url}",
                "elements": int(elements),
                "keys": keys,
                "size_bytes": int(len(raw)),
            }
            logger.info(f"JSON Azure procesado: {elements} elementos, {len(keys)} keys")
            return meta

        except json.JSONDecodeError as e:
            raise AirflowException(f"JSON mal formado: {e}")
        except ResourceNotFoundError:
            raise AirflowException(f"Blob no encontrado: {container}/{blob_name}")
        except AzureError as e:
            raise AirflowException(f"Error de Azure Blob: {e}") from e
        except Exception as e:
            raise AirflowException(f"Fallo general al leer JSON desde Azure: {e}") from e

    read_json_from_azure()

    # ========================== GCP (GCS) ==========================
    {%- elif cookiecutter.storage_backend == "gcp" and cookiecutter.ingest_format == "csv" %}

    def _get_gcs_client() -> "storage.Client":
        try:
            sac_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
            if sac_path and os.path.exists(sac_path):
                return storage.Client.from_service_account_json(sac_path)

            sac_json = os.getenv("GCP_SERVICE_ACCOUNT_JSON")
            if sac_json:
                from google.oauth2 import service_account
                info = _json.loads(sac_json)
                creds = service_account.Credentials.from_service_account_info(info)
                return storage.Client(credentials=creds, project=info.get("project_id"))

            if os.getenv("GCP_USE_DEFAULT_CREDENTIALS", "false").lower() == "true":
                return storage.Client()

            raise AirflowException(
                "No se encontraron credenciales de GCP. "
                "Usa GOOGLE_APPLICATION_CREDENTIALS, o GCP_SERVICE_ACCOUNT_JSON, "
                "o GCP_USE_DEFAULT_CREDENTIALS=true."
            )
        except (google_auth_exceptions.GoogleAuthError, Exception) as e:
            raise AirflowException(f"Fallo al inicializar cliente GCS: {e}") from e

    @task(task_id="read_csv_from_gcs", execution_timeout=timedelta(minutes=5))
    def read_csv_from_gcs():
        bucket_name = os.getenv("GCS_BUCKET")
        blob_name = os.getenv("GCS_CSV_BLOB")
        if not bucket_name or not blob_name:
            raise AirflowException("Faltan GCS_BUCKET o GCS_CSV_BLOB en el .env")

        try:
            client = _get_gcs_client()
            bucket = client.bucket(bucket_name)
            blob = bucket.blob(blob_name)
            if not blob.exists(client):
                raise AirflowException(f"Blob no encontrado: gs://{bucket_name}/{blob_name}")

            body = blob.download_as_bytes()
            df = pd.read_csv(io.BytesIO(body))
            rows, cols = df.shape
            meta = {
                "gcs_uri": f"gs://{bucket_name}/{blob_name}",
                "rows": int(rows),
                "columns": list(df.columns),
                "size_bytes": int(len(body)),
            }
            logger.info(f"CSV GCS procesado: {rows} filas, {len(df.columns)} columnas")
            return meta

        except gapi_exceptions.GoogleAPIError as e:
            raise AirflowException(f"Error de GCS: {e}") from e
        except Exception as e:
            raise AirflowException(f"Fallo general al leer CSV desde GCS: {e}") from e

    read_csv_from_gcs()

    {%- elif cookiecutter.storage_backend == "gcp" and cookiecutter.ingest_format == "json" %}

    def _get_gcs_client() -> "storage.Client":
        try:
            sac_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
            if sac_path and os.path.exists(sac_path):
                return storage.Client.from_service_account_json(sac_path)

            sac_json = os.getenv("GCP_SERVICE_ACCOUNT_JSON")
            if sac_json:
                from google.oauth2 import service_account
                info = _json.loads(sac_json)
                creds = service_account.Credentials.from_service_account_info(info)
                return storage.Client(credentials=creds, project=info.get("project_id"))

            if os.getenv("GCP_USE_DEFAULT_CREDENTIALS", "false").lower() == "true":
                return storage.Client()

            raise AirflowException(
                "No se encontraron credenciales de GCP. "
                "Usa GOOGLE_APPLICATION_CREDENTIALS, o GCP_SERVICE_ACCOUNT_JSON, "
                "o GCP_USE_DEFAULT_CREDENTIALS=true."
            )
        except (google_auth_exceptions.GoogleAuthError, Exception) as e:
            raise AirflowException(f"Fallo al inicializar cliente GCS: {e}") from e

    @task(task_id="read_json_from_gcs", execution_timeout=timedelta(minutes=5))
    def read_json_from_gcs():
        bucket_name = os.getenv("GCS_BUCKET")
        blob_name = os.getenv("GCS_JSON_BLOB")
        if not bucket_name or not blob_name:
            raise AirflowException("Faltan GCS_BUCKET o GCS_JSON_BLOB en el .env")

        try:
            client = _get_gcs_client()
            bucket = client.bucket(bucket_name)
            blob = bucket.blob(blob_name)
            if not blob.exists(client):
                raise AirflowException(f"Blob no encontrado: gs://{bucket_name}/{blob_name}")

            raw = blob.download_as_bytes()
            payload = json.loads(raw.decode("utf-8"))

            if isinstance(payload, list):
                elements = len(payload)
                keys = list(payload[0].keys()) if elements and isinstance(payload[0], dict) else []
            elif isinstance(payload, dict):
                elements = 1
                keys = list(payload.keys())
            else:
                raise AirflowException(f"JSON debe ser list o dict, recibido: {type(payload).__name__}")

            meta = {
                "gcs_uri": f"gs://{bucket_name}/{blob_name}",
                "elements": int(elements),
                "keys": keys,
                "size_bytes": int(len(raw)),
            }
            logger.info(f"JSON GCS procesado: {elements} elementos, {len(keys)} keys")
            return meta

        except json.JSONDecodeError as e:
            raise AirflowException(f"JSON mal formado: {e}")
        except gapi_exceptions.GoogleAPIError as e:
            raise AirflowException(f"Error de GCS: {e}") from e
        except Exception as e:
            raise AirflowException(f"Fallo general al leer JSON desde GCS: {e}") from e

    read_json_from_gcs()

    # ========================== LOCAL (fallback) ==========================
    {%- elif cookiecutter.storage_backend == "local" and cookiecutter.ingest_format == "csv" %}

    @task(task_id="read_csv_local", execution_timeout=timedelta(minutes=5))
    def read_csv_local():
        path = os.getenv("CSV_PATH", "/opt/airflow/dags/data/sample.csv")
        logger.info(f"Leyendo CSV: {path}")

        if not os.path.exists(path):
            raise AirflowException(f"Archivo no encontrado: {path}")

        size_bytes = os.path.getsize(path)
        try:
            with open(path, newline="", encoding="utf-8") as f:
                reader = csv.reader(f)
                header = next(reader, None)
                if not header:
                    raise AirflowException(f"CSV vacío o sin header: {path}")
                rows = sum(1 for _ in reader)
            meta = {
                "path": path,
                "rows": rows,
                "columns": header,
                "size_bytes": size_bytes,
            }
            logger.info(f"CSV procesado: {rows} filas, {len(header)} columnas")
            return meta
        except UnicodeDecodeError:
            raise AirflowException(f"Error de encoding en {path}. Intenta Latin-1 o verifica el formato")
        except csv.Error as e:
            raise AirflowException(f"CSV mal formado: {e}")

    read_csv_local()

    {%- elif cookiecutter.storage_backend == "local" and cookiecutter.ingest_format == "json" %}

    @task(task_id="read_json_local", execution_timeout=timedelta(minutes=5))
    def read_json_local():
        path = os.getenv("JSON_PATH", "/opt/airflow/dags/data/sample.json")
        logger.info(f"Leyendo JSON: {path}")

        if not os.path.exists(path):
            raise AirflowException(f"Archivo no encontrado: {path}")

        size_bytes = os.path.getsize(path)
        try:
            with open(path, "r", encoding="utf-8") as f:
                payload = json.load(f)

            if isinstance(payload, list):
                if not payload:
                    logger.warning(f"JSON es una lista vacía: {path}")
                    elements, keys = 0, []
                else:
                    elements = len(payload)
                    keys = list(payload[0].keys()) if isinstance(payload[0], dict) else []
            elif isinstance(payload, dict):
                elements = 1
                keys = list(payload.keys())
            else:
                raise AirflowException(f"JSON debe ser list o dict, recibido: {type(payload).__name__}")

            meta = {
                "path": path,
                "elements": elements,
                "keys": keys,
                "size_bytes": size_bytes,
            }
            logger.info(f"JSON procesado: {elements} elementos, {len(keys)} keys")
            return meta

        except json.JSONDecodeError as e:
            raise AirflowException(f"JSON mal formado: {e}")
        except UnicodeDecodeError:
            raise AirflowException(f"Error de encoding en {path}")

    read_json_local()

    {%- else %}

    @task(task_id="unsupported_selection")
    def unsupported_selection():
        raise AirflowException(
            "Combinación no soportada. Usa storage_backend en [s3, azure, gcp, local] "
            "e ingest_format en [csv, json]."
        )
    unsupported_selection()

    {%- endif %}
