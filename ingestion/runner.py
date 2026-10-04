import hashlib
import hmac
import json
import os
import tempfile
import time
from pathlib import Path

import boto3
import requests
from django.conf import settings
from django.db import transaction
from django.utils import timezone

from .models import ImportFile, ImportJob, ProviderDataset
from .providers import ProviderImportError, get_provider


def _storage_client():
    config = settings.CLOUD_STORAGE_CONFIG
    return boto3.client(
        's3',
        endpoint_url=config.get('S3_ENDPOINT'),
        aws_access_key_id=config.get('ACCESS_KEY'),
        aws_secret_access_key=config.get('SECRET_KEY'),
        region_name=config.get('REGION', 'us-east-1'),
        verify=config.get('VERIFY_SSL', True),
    )


def _checksum_and_size(path):
    digest = hashlib.sha256()
    size = 0
    with open(path, 'rb') as source:
        while True:
            chunk = source.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def _safe_name(provider_path):
    name = Path(provider_path).name.replace('\\', '_')
    return name or 'dataset-file'


def _send_gui_manifest(job, snapshot, assets):
    payload = {
        'request_key': job.request_key,
        'provider': snapshot.provider,
        'external_dataset_id': snapshot.dataset_id,
        'owner_user_id': job.owner_user_id,
        'metadata': snapshot.metadata,
        'assets': assets,
    }
    body = json.dumps(
        payload,
        sort_keys=True,
        separators=(',', ':'),
        ensure_ascii=False,
    ).encode('utf-8')
    timestamp = str(int(time.time()))
    signature = hmac.new(
        settings.GUI_IMPORT_HMAC_SECRET.encode('utf-8'),
        timestamp.encode('ascii') + b'.' + body,
        hashlib.sha256,
    ).hexdigest()
    try:
        response = requests.post(
            settings.GUI_IMPORT_URL,
            data=body,
            headers={
                'Content-Type': 'application/json',
                'X-DataHub-Timestamp': timestamp,
                'X-DataHub-Signature': signature,
            },
            timeout=(10, settings.PROVIDER_HTTP_TIMEOUT),
        )
        response.raise_for_status()
        result = response.json()
    except (requests.RequestException, ValueError) as exc:
        raise ProviderImportError('GUI_HANDOFF_FAILED') from exc
    return result


def process_import_job(job_id):
    with transaction.atomic():
        job = ImportJob.objects.select_for_update().select_related('provider_dataset').get(pk=job_id)
        if job.status == ImportJob.Status.SUCCEEDED:
            return job
        if job.status == ImportJob.Status.RUNNING:
            raise ProviderImportError('IMPORT_ALREADY_RUNNING')
        job.status = ImportJob.Status.RUNNING
        job.attempt_count += 1
        job.started_at = timezone.now()
        job.error_code = ''
        job.error_message = ''
        job.save(update_fields=['status', 'attempt_count', 'started_at', 'error_code', 'error_message'])

    snapshot = None
    try:
        provider = get_provider(job.provider_dataset.provider, job.provider_dataset.provider_dataset_id)
        snapshot = provider.discover(job.provider_dataset.provider_dataset_id)
        if len(snapshot.files) > settings.IMPORT_MAX_FILES:
            raise ProviderImportError('IMPORT_FILE_LIMIT_EXCEEDED')
        if not settings.IMPORT_QUARANTINE_BUCKET:
            raise ProviderImportError('QUARANTINE_BUCKET_NOT_CONFIGURED')
        job.provider_dataset.revision = snapshot.revision
        job.provider_dataset.source_url = snapshot.source_url
        job.provider_dataset.license = snapshot.license
        job.provider_dataset.metadata = snapshot.metadata
        job.provider_dataset.save(update_fields=['revision', 'source_url', 'license', 'metadata', 'discovered_at'])

        client = _storage_client()
        request_prefix = hashlib.sha256(job.request_key.encode('utf-8')).hexdigest()
        assets = []
        total_bytes = 0
        for provider_file in snapshot.files:
            with tempfile.NamedTemporaryFile(prefix='datahub-import-', delete=False) as temporary:
                temporary_path = temporary.name
            try:
                provider.download(provider_file, temporary_path)
                digest, byte_size = _checksum_and_size(temporary_path)
                total_bytes += byte_size
                if total_bytes > settings.IMPORT_MAX_BYTES:
                    raise ProviderImportError('IMPORT_BYTE_LIMIT_EXCEEDED')
                object_key = (
                    f'external-imports/{snapshot.provider}/{request_prefix}/'
                    f'{hashlib.sha256(provider_file.path.encode()).hexdigest()[:12]}-{_safe_name(provider_file.path)}'
                )
                client.upload_file(temporary_path, settings.IMPORT_QUARANTINE_BUCKET, object_key)
                ImportFile.objects.update_or_create(
                    import_job=job,
                    provider_path=provider_file.path,
                    defaults={
                        'bucket': settings.IMPORT_QUARANTINE_BUCKET,
                        'object_key': object_key,
                        'byte_size': byte_size,
                        'sha256': digest,
                        'media_type': provider_file.media_type,
                        'status': ImportFile.Status.UPLOADED,
                        'uploaded_at': timezone.now(),
                        'error_message': '',
                    },
                )
                assets.append({
                    'bucket': settings.IMPORT_QUARANTINE_BUCKET,
                    'object_key': object_key,
                    'original_name': _safe_name(provider_file.path),
                    'byte_size': byte_size,
                    'sha256': digest,
                    'media_type': provider_file.media_type,
                })
            finally:
                try:
                    os.unlink(temporary_path)
                except FileNotFoundError:
                    pass

        result = _send_gui_manifest(job, snapshot, assets)
        job.status = ImportJob.Status.SUCCEEDED
        job.gui_dataset_id = result.get('dataset_id')
        job.gui_dataset_version_id = result.get('dataset_version_id')
        job.gui_pipeline_run_id = result.get('pipeline_run_id')
        job.finished_at = timezone.now()
        job.save(update_fields=[
            'status', 'gui_dataset_id', 'gui_dataset_version_id',
            'gui_pipeline_run_id', 'finished_at',
        ])
        return job
    except ProviderImportError as exc:
        job.status = ImportJob.Status.FAILED
        job.error_code = exc.code
        job.error_message = str(exc)[:2000]
        job.finished_at = timezone.now()
        job.save(update_fields=['status', 'error_code', 'error_message', 'finished_at'])
        raise
    except Exception as exc:
        job.status = ImportJob.Status.FAILED
        job.error_code = 'IMPORT_FAILED'
        job.error_message = str(exc)[:2000]
        job.finished_at = timezone.now()
        job.save(update_fields=['status', 'error_code', 'error_message', 'finished_at'])
        raise ProviderImportError('IMPORT_FAILED', str(exc)) from exc
