"""Connection to Databricks, using the host and token in .env.

    python -m ft_pipeline.dbx        check that the connection and setup work
"""
import os
import sys

from dotenv import load_dotenv
from databricks.sdk import WorkspaceClient

load_dotenv()


def catalog() -> str:
    return os.environ.get("DATABRICKS_CATALOG", "freshtrack")


def volume_path(*parts: str) -> str:
    """Path inside the landing volume, e.g. /Volumes/freshtrack/bronze/landing/backfill."""
    return "/".join([f"/Volumes/{catalog()}/bronze/landing", *parts])


def client() -> WorkspaceClient:
    host, token = os.environ.get("DATABRICKS_HOST"), os.environ.get("DATABRICKS_TOKEN")
    if not host or not token or "<" in host:
        sys.exit("Set DATABRICKS_HOST and DATABRICKS_TOKEN in .env first.")
    return WorkspaceClient(host=host, token=token)


def check() -> None:
    w = client()
    me = w.current_user.me()
    print(f"Connected as {me.user_name}")

    schemas = sorted(s.name for s in w.schemas.list(catalog_name=catalog()))
    print(f"Schemas in catalog '{catalog()}': {', '.join(schemas)}")
    missing = {"bronze", "silver", "gold"} - set(schemas)
    if missing:
        sys.exit(f"Missing schemas: {', '.join(sorted(missing))}. Run databricks/setup.sql first.")

    vol = w.volumes.read(f"{catalog()}.bronze.landing")
    print(f"Landing volume ready: {vol.full_name}")
    print(f"Files will go to:     {volume_path()}")


if __name__ == "__main__":
    check()