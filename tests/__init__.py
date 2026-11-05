import os
import random
import string

# Athena DuckDB beta: botocore loads the Athena service model of the pre-release
# AWS CLI v2 from beta/botocore-data, which no boto3/botocore release has yet.
# It is set before any boto3 session is created. Remove it with beta/ once a
# release ships the model (pyathena-dev/PyAthena-private#6).
_BETA_DATA_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "beta", "botocore-data"
)
os.environ["AWS_DATA_PATH"] = os.pathsep.join(
    p for p in (_BETA_DATA_PATH, os.getenv("AWS_DATA_PATH")) if p
)

SQLALCHEMY_CONNECTION_STRING = (
    "awsathena+rest://athena.{region_name}.amazonaws.com:443/"
    "{schema_name}?s3_staging_dir={s3_staging_dir}&location={location}"
)
ASYNC_SQLALCHEMY_CONNECTION_STRING = (
    "awsathena+aiorest://athena.{region_name}.amazonaws.com:443/"
    "{schema_name}?s3_staging_dir={s3_staging_dir}&location={location}"
)


class Env:
    def __init__(self):
        self.region_name = os.getenv("AWS_DEFAULT_REGION")
        assert self.region_name, "Required environment variable `AWS_DEFAULT_REGION` not found."
        self.s3_staging_dir = os.getenv("AWS_ATHENA_S3_STAGING_DIR")
        assert self.s3_staging_dir, (
            "Required environment variable `AWS_ATHENA_S3_STAGING_DIR` not found."
        )
        self.s3_staging_bucket, self.s3_staging_key = self.s3_staging_dir.replace(
            "s3://", ""
        ).split("/", 1)
        self.work_group = os.getenv("AWS_ATHENA_WORKGROUP")
        assert self.work_group, "Required environment variable `AWS_ATHENA_WORKGROUP` not found."
        self.spark_work_group = os.getenv("AWS_ATHENA_SPARK_WORKGROUP")
        assert self.spark_work_group, (
            "Required environment variable `AWS_ATHENA_SPARK_WORKGROUP` not found."
        )
        self.default_work_group = os.getenv("AWS_ATHENA_DEFAULT_WORKGROUP", "primary")
        self.managed_work_group = os.getenv("AWS_ATHENA_MANAGED_WORKGROUP")
        # Athena DuckDB workgroups, with managed query results and with an S3
        # result location; the DuckDB tests skip when they are unset.
        self.duckdb_work_group = os.getenv("AWS_ATHENA_DUCKDB_WORKGROUP")
        self.duckdb_s3_work_group = os.getenv("AWS_ATHENA_DUCKDB_S3_WORKGROUP")
        self.schema = "pyathena_test_" + "".join(
            random.choices(string.ascii_lowercase + string.digits, k=10)
        )
        # Optional Amazon S3 Tables configuration. `s3tables_catalog` is the
        # registered table-bucket catalog, e.g. "s3tablescatalog/<table-bucket>".
        # The test session creates its own namespace in it, named like the schema,
        # because a table dropped during a listing of a shared namespace fails
        # the listing. The S3 Tables tests skip when the catalog is unset.
        self.s3tables_catalog = os.getenv("AWS_ATHENA_S3_TABLES_CATALOG")
        self.s3tables_namespace = self.schema if self.s3tables_catalog else None
        self.s3_filesystem_test_file_key = (
            f"{self.s3_staging_key}{self.schema}/filesystem/test_read/test.dat"
        )


ENV = Env()
