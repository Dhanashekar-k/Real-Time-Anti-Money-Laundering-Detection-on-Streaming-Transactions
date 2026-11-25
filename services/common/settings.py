"""Environment settings shared by the services (scorer, alerts; the API and agent follow).

The database password default mirrors the compose file's
`${AML_SERVICE_DB_PASSWORD:-aml_service_dev}`: a development default for the local stack, never a
production secret. A deployment sets the variable.
"""

import os

DB_HOST = os.environ.get("AML_DB_HOST", "localhost")
DB_PORT = int(os.environ.get("AML_DB_PORT", "5432"))
DB_NAME = os.environ.get("AML_DB_NAME", "aml")
SERVICE_DB_USER = "aml_service"  # a service never connects as `postgres` (D28, M05 v2)
SERVICE_DB_PASSWORD = os.environ.get("AML_SERVICE_DB_PASSWORD", "aml_service_dev")

MLFLOW_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5001")
