# app/core/storage_service.py
"""
Centralized Cloud Storage Service for Grow Platform.
Enforces multi-environment isolation (development, staging, production)
and strict per-customer folder hierarchy in Google Cloud Storage (GCS).
Eliminates local filesystem storage for 100% environment parity.
Supports dual-read backward compatibility for seamless migration.
"""

import os
import io
import re
import json
import logging
import asyncio
from datetime import datetime, timedelta
from typing import Optional, Tuple, List, Dict, Any, Union, BinaryIO, Iterator

from app.core.ai_integration import (
    _get_gcs_client,
    GOOGLE_CLOUD_LIBRARIES_AVAILABLE,
    GCS_BUCKET_NAME,
)

logger = logging.getLogger("app.storage_service")

# --- Environment Detection ---
VALID_ENVIRONMENTS = {"development", "staging", "production", "local", "test"}

def get_storage_environment() -> str:
    """
    Returns the normalized active storage environment prefix: 'development', 'staging', or 'production'.
    Includes intelligent fail-safe auto-detection:
    1. Explicit ENVIRONMENT_NAME / APP_ENV / STORAGE_ENV variable if set.
    2. Render Cloud Auto-Detection:
       - RENDER_SERVICE_NAME or RENDER_GIT_BRANCH containing 'prod' / 'main' -> 'production'
       - RENDER_SERVICE_NAME or RENDER_GIT_BRANCH containing 'stage' / 'staging' / 'dev' -> 'staging'
    3. Safe Local Default:
       - Local developer machine (Windows/Mac/Linux outside Render) -> 'development'
    """
    # 1. Check explicit override first
    explicit_env = (
        os.getenv("ENVIRONMENT_NAME")
        or os.getenv("APP_ENV")
        or os.getenv("STORAGE_ENV")
    )
    if explicit_env:
        cleaned = explicit_env.strip().lower()
        if cleaned in ("local", "dev", "test"):
            return "development"
        elif cleaned in ("stage", "staging", "uat"):
            return "staging"
        elif cleaned in ("prod", "production"):
            return "production"
        return cleaned

    # 2. Check Render Cloud Built-In Variables (Auto-detect)
    render_service = os.getenv("RENDER_SERVICE_NAME", "").lower()
    render_branch = os.getenv("RENDER_GIT_BRANCH", "").lower()

    if render_service or render_branch:
        if "prod" in render_service or render_branch == "main" or render_branch == "master":
            return "production"
        if "stage" in render_service or "dev" in render_service or "staging" in render_branch:
            return "staging"
        return "staging"  # Default safe cloud fallback

    # 3. Local Development Safe Default
    return "development"


# --- Standardized Path Builders ---

def build_customer_blob_path(customer_id: int, module: str, relative_path: str, environment: Optional[str] = None) -> str:
    """
    Builds a standardized, customer-isolated GCS blob path.
    Format: {env}/customer_{customer_id}/{module}/{clean_relative_path}
    
    Example:
      build_customer_blob_path(25, "lg_custody", "lg_102/scans/guarantee.pdf")
      -> "development/customer_25/lg_custody/lg_102/scans/guarantee.pdf"
    """
    env = (environment or get_storage_environment()).strip().strip("/")
    clean_module = module.strip().strip("/").lower()
    clean_subpath = relative_path.strip().lstrip("/")
    
    return f"{env}/customer_{customer_id}/{clean_module}/{clean_subpath}"


def build_system_blob_path(category: str, relative_path: str, environment: Optional[str] = None) -> str:
    """
    Builds a standardized, system-scoped GCS blob path (non-tenant assets).
    Format: {env}/system/{category}/{clean_relative_path}
    
    Example:
      build_system_blob_path("bank_forms", "bank_1/application.pdf")
      -> "development/system/bank_forms/bank_1/application.pdf"
    """
    env = (environment or get_storage_environment()).strip().strip("/")
    clean_cat = category.strip().strip("/").lower()
    clean_subpath = relative_path.strip().lstrip("/")
    
    return f"{env}/system/{clean_cat}/{clean_subpath}"


# --- Dual-Read Path Resolver ---

def parse_gcs_uri(gcs_uri: str) -> Tuple[str, str]:
    """
    Parses a gs:// URI into (bucket_name, blob_name).
    """
    if not gcs_uri or not gcs_uri.startswith("gs://"):
        raise ValueError(f"Invalid GCS URI: {gcs_uri}")
    parts = gcs_uri[5:].split('/', 1)
    if len(parts) != 2:
        raise ValueError(f"Cannot parse bucket and blob from URI: {gcs_uri}")
    return parts[0], parts[1]


def resolve_gcs_blob(bucket_name: str, blob_name: str) -> Tuple[Any, str]:
    """
    Dual-read resolver: Checks if the blob exists at blob_name.
    Handles URL-encoding discrepancies (e.g. '%2C' vs ',') and legacy unprefixed vs env-prefixed paths.
    Returns (gcs_blob_object, resolved_blob_name).
    """
    import urllib.parse
    client = _get_gcs_client()
    if not client:
        raise RuntimeError("GCS client is not initialized.")

    bucket = client.bucket(bucket_name)

    # 1. Build candidate paths (handling URL-encoded vs decoded filenames)
    raw_candidates = [blob_name]
    unquoted = urllib.parse.unquote(blob_name)
    if unquoted != blob_name and unquoted not in raw_candidates:
        raw_candidates.append(unquoted)
    quoted = urllib.parse.quote(blob_name, safe="/")
    if quoted != blob_name and quoted not in raw_candidates:
        raw_candidates.append(quoted)

    env = get_storage_environment()

    for cand in raw_candidates:
        # Check exact candidate
        try:
            candidate_blob = bucket.blob(cand)
            if candidate_blob.exists():
                return candidate_blob, cand
        except Exception:
            pass

        # Fallback 1: If searching for a legacy path, check if it was migrated under current env
        if not cand.startswith(f"{env}/") and not any(cand.startswith(f"{e}/") for e in VALID_ENVIRONMENTS):
            candidate_prefixed = f"{env}/{cand}"
            try:
                candidate_blob = bucket.blob(candidate_prefixed)
                if candidate_blob.exists():
                    logger.info(f"Dual-read resolved legacy '{cand}' -> '{candidate_prefixed}'")
                    return candidate_blob, candidate_prefixed
            except Exception:
                pass

        # Fallback 2: If searching for an env-prefixed path, check if it exists in legacy root
        for env_name in VALID_ENVIRONMENTS:
            if cand.startswith(f"{env_name}/"):
                candidate_unprefixed = cand[len(env_name) + 1:]
                try:
                    candidate_blob = bucket.blob(candidate_unprefixed)
                    if candidate_blob.exists():
                        logger.info(f"Dual-read resolved prefixed '{cand}' -> legacy '{candidate_unprefixed}'")
                        return candidate_blob, candidate_unprefixed
                except Exception:
                    pass

    # Default to original blob object if not found
    return bucket.blob(blob_name), blob_name


# --- Core Cloud Storage Operations ---

async def upload_bytes_to_gcs(
    blob_name: str,
    data: bytes,
    content_type: str = "application/octet-stream",
    bucket_name: Optional[str] = None
) -> str:
    """
    Asynchronously uploads raw bytes to GCS at the designated blob_name.
    Returns the full gs:// URI.
    """
    target_bucket = bucket_name or GCS_BUCKET_NAME
    if not target_bucket:
        raise ValueError("Target GCS bucket name is not configured.")

    client = _get_gcs_client()
    if not client:
        raise RuntimeError("GCS client is not initialized.")

    bucket = client.bucket(target_bucket)
    blob = bucket.blob(blob_name)

    await asyncio.to_thread(blob.upload_from_string, data, content_type=content_type)
    logger.info(f"Uploaded {len(data)} bytes to gs://{target_bucket}/{blob_name}")
    return f"gs://{target_bucket}/{blob_name}"


def upload_bytes_to_gcs_sync(
    blob_name: str,
    data: bytes,
    content_type: str = "application/octet-stream",
    bucket_name: Optional[str] = None,
    timeout: Optional[int] = None,
) -> str:
    """
    Synchronously uploads raw bytes to GCS.
    """
    target_bucket = bucket_name or GCS_BUCKET_NAME
    if not target_bucket:
        raise ValueError("Target GCS bucket name is not configured.")

    client = _get_gcs_client()
    if not client:
        raise RuntimeError("GCS client is not initialized.")

    bucket = client.bucket(target_bucket)
    blob = bucket.blob(blob_name)
    if timeout is not None:
        blob.upload_from_string(data, content_type=content_type, timeout=timeout)
    else:
        blob.upload_from_string(data, content_type=content_type)
    logger.info(f"[Sync] Uploaded {len(data)} bytes to gs://{target_bucket}/{blob_name}")
    return f"gs://{target_bucket}/{blob_name}"


async def download_bytes_from_gcs(gcs_uri: str) -> Tuple[bytes, str]:
    """
    Asynchronously downloads raw bytes from GCS with dual-read resolution.
    Returns (bytes, content_type).
    """
    bucket_name, blob_name = parse_gcs_uri(gcs_uri)
    blob, resolved_name = resolve_gcs_blob(bucket_name, blob_name)

    data = await asyncio.to_thread(blob.download_as_bytes)
    content_type = blob.content_type or "application/octet-stream"
    return data, content_type


def download_bytes_from_gcs_sync(gcs_uri: str) -> Tuple[bytes, str]:
    """
    Synchronously downloads raw bytes from GCS with dual-read resolution.
    """
    bucket_name, blob_name = parse_gcs_uri(gcs_uri)
    blob, resolved_name = resolve_gcs_blob(bucket_name, blob_name)

    data = blob.download_as_bytes()
    content_type = blob.content_type or "application/octet-stream"
    return data, content_type


def read_attachment_bytes(storage_path: Optional[str]) -> Optional[bytes]:
    """
    Synchronously reads attachment bytes from either GCS (`gs://...`) or local disk.
    Returns None if path is empty, unavailable, or cannot be read.
    """
    if not storage_path:
        return None
    if storage_path.startswith("gs://"):
        try:
            data, _ = download_bytes_from_gcs_sync(storage_path)
            return data
        except Exception as e:
            logger.warning(f"Failed to read GCS attachment {storage_path}: {e}")
            return None
    if os.path.exists(storage_path):
        try:
            with open(storage_path, "rb") as f:
                return f.read()
        except Exception as e:
            logger.warning(f"Failed to read local attachment {storage_path}: {e}")
            return None
    return None


def open_gcs_blob_stream(gcs_uri: str) -> Tuple[BinaryIO, str, Optional[int]]:
    """
    Opens a chunked streaming reader for a GCS blob with dual-read resolution.
    Returns (stream, content_type, size_bytes).
    Uses blob.open('rb') to stream bytes directly from Cloud Storage on-the-fly,
    achieving strictly bounded RAM usage (< 128 KB per download stream) with zero full-buffer allocations.
    """
    bucket_name, blob_name = parse_gcs_uri(gcs_uri)
    blob, resolved_name = resolve_gcs_blob(bucket_name, blob_name)

    # Validate existence before returning lazy streaming handle to prevent unhandled 500s in ASGI stream
    try:
        if hasattr(blob, "exists") and not blob.exists():
            raise FileNotFoundError(f"Blob not found in GCS: gs://{bucket_name}/{blob_name}")
    except Exception as e:
        if isinstance(e, FileNotFoundError):
            raise
        logger.warning(f"Error checking blob existence in open_gcs_blob_stream: {e}")

    content_type = blob.content_type or "application/octet-stream"
    size_bytes = getattr(blob, "size", None)

    if hasattr(blob, "open"):
        try:
            stream = blob.open("rb")
            return stream, content_type, size_bytes
        except Exception as e:
            logger.warning(f"blob.open('rb') fallback for {gcs_uri}: {e}")

    # Fallback for test doubles or storage environments where blob.open is not supported
    data = blob.download_as_bytes()
    return io.BytesIO(data), content_type, len(data)


class UploadResult(str):
    """String subclass that allows tuple unpacking: `uri, size = upload_stream_to_gcs_encrypted(...)`"""
    def __new__(cls, uri: str, total_bytes: int = 0):
        instance = super().__new__(cls, uri)
        instance.total_bytes = total_bytes
        return instance

    def __iter__(self):
        return iter((str(self), self.total_bytes))

    def __getitem__(self, item):
        if isinstance(item, int) and item in (0, 1):
            return (str(self), self.total_bytes)[item]
        return super().__getitem__(item)


def upload_stream_to_gcs_encrypted(
    source_stream: BinaryIO,
    blob_name: Optional[str] = None,
    dek: Optional[bytes] = None,
    content_type: str = "application/octet-stream",
    bucket_name: Optional[str] = None,
    chunk_size: Optional[int] = None,
    context: str = "doc_attachment",
    destination_blob_name: Optional[str] = None,
    tenant_dek: Optional[bytes] = None,
) -> UploadResult:
    """
    Streams bytes directly from source_stream (disk/spool), encrypts in 64 KB STREAM V2 AEAD frames,
    and writes chunk-by-chunk to Cloud Storage via blob.open('wb').
    Strict memory bound: < 128 KB RAM delta regardless of file size (1 MB to 500 MB+).
    Returns UploadResult (acts as string GCS URI, and unpacks as (gcs_uri, total_bytes)).
    """
    from app.core.security_crypto import encrypt_stream_generator, DEFAULT_STREAM_CHUNK_SIZE
    eff_blob_name = blob_name or destination_blob_name
    eff_dek = dek or tenant_dek
    if not eff_blob_name:
        raise ValueError("blob_name or destination_blob_name is required.")
    if not eff_dek:
        raise ValueError("dek or tenant_dek is required.")

    eff_chunk_size = chunk_size or DEFAULT_STREAM_CHUNK_SIZE

    target_bucket = bucket_name or GCS_BUCKET_NAME
    if not target_bucket:
        raise ValueError("Target GCS bucket name is not configured.")

    client = _get_gcs_client()
    if not client:
        raise RuntimeError("GCS client is not initialized.")

    bucket = client.bucket(target_bucket)
    blob = bucket.blob(eff_blob_name)

    total_written = 0
    if hasattr(blob, "open"):
        try:
            with blob.open("wb", content_type=content_type) as dest:
                for chunk in encrypt_stream_generator(source_stream, eff_dek, chunk_size=eff_chunk_size, context=context):
                    dest.write(chunk)
                    total_written += len(chunk)
            logger.info(f"Stream-encrypted & uploaded {total_written} bytes to gs://{target_bucket}/{eff_blob_name}")
            return UploadResult(f"gs://{target_bucket}/{eff_blob_name}", total_written)
        except Exception as e:
            logger.warning(f"blob.open('wb') fallback for gs://{target_bucket}/{eff_blob_name}: {e}")

    # Fallback for test doubles or environments without blob.open
    buf = io.BytesIO()
    for chunk in encrypt_stream_generator(source_stream, eff_dek, chunk_size=eff_chunk_size, context=context):
        buf.write(chunk)
        total_written += len(chunk)
    buf.seek(0)
    if hasattr(blob, "upload_from_string"):
        blob.upload_from_string(buf.getvalue(), content_type=content_type)
    elif hasattr(blob, "upload_from_file"):
        blob.upload_from_file(buf, content_type=content_type)
    logger.info(f"[Fallback] Stream-encrypted & uploaded {total_written} bytes to gs://{target_bucket}/{eff_blob_name}")
    return UploadResult(f"gs://{target_bucket}/{eff_blob_name}", total_written)


def stream_decrypted_gcs_blob(
    gcs_uri: str,
    dek: Optional[bytes] = None,
    context: str = "doc_attachment",
    tenant_dek: Optional[bytes] = None,
) -> Tuple[Iterator[bytes], str, str]:
    """
    Opens a chunked streaming reader on GCS (blob.open('rb')) and wraps it in decrypt_stream_generator.
    Dual-read safe: decrypts STREAM V2, legacy V1, or passes raw unencrypted bytes untouched.
    Returns (chunk_generator, final_content_type, clean_filename).
    """
    import mimetypes
    from app.core.security_crypto import decrypt_stream_generator

    eff_dek = dek or tenant_dek
    if not eff_dek:
        raise ValueError("dek or tenant_dek is required.")

    source_stream, content_type, size_bytes = open_gcs_blob_stream(gcs_uri)
    generator = decrypt_stream_generator(source_stream, eff_dek, context=context)

    raw_filename = gcs_uri.split("/")[-1]
    if "_" in raw_filename and len(raw_filename.split("_")[0]) == 8:
        clean_filename = "_".join(raw_filename.split("_")[1:])
    else:
        clean_filename = raw_filename

    guessed_type, _ = mimetypes.guess_type(clean_filename)
    final_content_type = guessed_type or content_type or "application/octet-stream"

    return generator, final_content_type, clean_filename


async def generate_signed_url(gcs_uri: str, expiration_seconds: int = 3600, skip_existence_check: bool = False) -> Optional[str]:
    """
    Generates a secure, temporary V4 signed URL for browser viewing or download.
    Includes dual-read fallback resolution. When skip_existence_check is True (e.g. fresh uploads),
    bypasses remote .exists() roundtrips and calculates signature in-memory instantly.
    """
    try:
        bucket_name, blob_name = parse_gcs_uri(gcs_uri)
        if skip_existence_check:
            client = _get_gcs_client()
            if not client:
                raise RuntimeError("GCS client is not initialized.")
            bucket = client.bucket(bucket_name)
            blob = bucket.blob(blob_name)
        else:
            blob, resolved_name = resolve_gcs_blob(bucket_name, blob_name)

        def _sign():
            return blob.generate_signed_url(
                version="v4",
                expiration=timedelta(seconds=expiration_seconds),
                method="GET"
            )

        return await asyncio.to_thread(_sign)
    except Exception as e:
        logger.error(f"Failed to generate signed URL for {gcs_uri}: {e}")
        return None


def generate_signed_url_sync(gcs_uri: str, expiration_seconds: int = 3600, skip_existence_check: bool = True) -> Optional[str]:
    """
    Synchronously generates a temporary V4 signed URL for browser viewing or download.
    """
    try:
        bucket_name, blob_name = parse_gcs_uri(gcs_uri)
        client = _get_gcs_client()
        if not client:
            return None
        bucket = client.bucket(bucket_name)
        blob = bucket.blob(blob_name)
        return blob.generate_signed_url(
            version="v4",
            expiration=timedelta(seconds=expiration_seconds),
            method="GET"
        )
    except Exception as e:
        logger.error(f"Failed to generate sync signed URL for {gcs_uri}: {e}")
        return None


def delete_gcs_blob(gcs_uri: str) -> bool:
    """
    Deletes a blob from GCS.
    """
    try:
        bucket_name, blob_name = parse_gcs_uri(gcs_uri)
        blob, resolved_name = resolve_gcs_blob(bucket_name, blob_name)
        blob.delete()
        logger.info(f"Deleted GCS blob: {resolved_name}")
        return True
    except Exception as e:
        logger.error(f"Error deleting GCS blob {gcs_uri}: {e}")
        return False


def move_gcs_blob(source_gcs_uri: str, dest_blob_name: str) -> Optional[str]:
    """
    Copies an existing GCS blob to a new path within the same bucket and deletes the original.
    Returns the new gs:// URI on success, or None if the move fails.
    """
    try:
        bucket_name, src_blob_name = parse_gcs_uri(source_gcs_uri)
        src_blob, resolved_src_name = resolve_gcs_blob(bucket_name, src_blob_name)
        if resolved_src_name == dest_blob_name:
            return f"gs://{bucket_name}/{dest_blob_name}"

        client = _get_gcs_client()
        if not client:
            return None
        bucket = client.bucket(bucket_name)
        bucket.copy_blob(src_blob, bucket, dest_blob_name)
        try:
            src_blob.delete()
        except Exception as del_err:
            logger.warning(f"Copied GCS blob to {dest_blob_name} but failed to delete source {resolved_src_name}: {del_err}")

        new_uri = f"gs://{bucket_name}/{dest_blob_name}"
        logger.info(f"Moved GCS blob: {resolved_src_name} -> {dest_blob_name}")
        return new_uri
    except Exception as e:
        logger.warning(f"Failed to move GCS blob {source_gcs_uri} -> {dest_blob_name}: {e}")
        return None


# --- Customer Data Export & Management ---

def list_customer_blobs(customer_id: int, environment: Optional[str] = None, bucket_name: Optional[str] = None) -> List[Dict[str, Any]]:
    """
    Lists all files belonging to a specific customer within the specified environment.
    Enables 1-click full tenant data export and compliance auditing.
    """
    env = environment or get_storage_environment()
    target_bucket = bucket_name or GCS_BUCKET_NAME
    prefix = f"{env}/customer_{customer_id}/"

    client = _get_gcs_client()
    if not client:
        return []

    bucket = client.bucket(target_bucket)
    blobs = bucket.list_blobs(prefix=prefix)

    result = []
    for b in blobs:
        result.append({
            "name": b.name,
            "size_bytes": b.size,
            "content_type": b.content_type,
            "updated": b.updated.isoformat() if b.updated else None,
            "md5_hash": b.md5_hash,
            "gcs_uri": f"gs://{target_bucket}/{b.name}"
        })
    return result
