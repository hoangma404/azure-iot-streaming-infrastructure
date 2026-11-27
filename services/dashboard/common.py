import os
from datetime import datetime, timezone

from azure.core.exceptions import ResourceExistsError
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient


def blob_service_client():
    connection_string = os.getenv("AZURE_STORAGE_CONNECTION_STRING", "").strip()

    if connection_string:
        return BlobServiceClient.from_connection_string(connection_string)

    account_url = os.getenv("AZURE_STORAGE_ACCOUNT_URL", "").strip()
    if not account_url:
        raise RuntimeError(
            "AZURE_STORAGE_ACCOUNT_URL is missing. "
            "Set the Azure Storage account URL."
        )

    credential = DefaultAzureCredential()
    return BlobServiceClient(
        account_url=account_url,
        credential=credential
    )


def ensure_container(service, container_name):
    container = service.get_container_client(container_name)
    try:
        container.create_container()
    except ResourceExistsError:
        pass
    return container


def utc_now():
    return datetime.now(timezone.utc).isoformat()
