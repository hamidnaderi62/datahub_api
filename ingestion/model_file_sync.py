"""Explicit, version-pinned model file mirroring after metadata import."""

import hashlib
import os
import re
import shutil
import tarfile
import tempfile
import threading
import uuid
from contextlib import contextmanager, nullcontext
from datetime import timedelta
from pathlib import PurePosixPath
from types import SimpleNamespace
from urllib.parse import urlparse

import requests
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import ClientError
from django.conf import settings
from django.core.exceptions import ValidationError
from django.db import IntegrityError, close_old_connections, transaction
from django.db.models import Q
from django.utils import timezone
from huggingface_hub import HfApi, hf_hub_url

from .model_imports import ModelSnapshot, _send_gui
from .models import ImportJob, ModelFileSyncJob, ModelImportJob, ProviderDataset
from .providers import KaggleProvider, ProviderImportError
from .runner import _storage_client


SAFE_PATH = re.compile(r'^[^\x00-\x1f]{1,1000}$')
KAGGLE_REF = re.compile(r'^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+/[A-Za-z0-9._-]+/[A-Za-z0-9._-]+/[1-9][0-9]*$')
HF_REVISION = re.compile(r'^[a-f0-9]{40}$')
TRANSFER = TransferConfig(multipart_threshold=16 * 1024 * 1024, multipart_chunksize=16 * 1024 * 1024, max_concurrency=4)
LEASE_SECONDS = 600
HEARTBEAT_SECONDS = 30
MAX_RECOVERY_ATTEMPTS = 3
STREAM_CHUNK_BYTES = 1024 * 1024
S3_PART_BYTES = 16 * 1024 * 1024
SHA256 = re.compile(r'^[a-f0-9]{64}$')


class ModelFileSyncPrerequisiteError(Exception):
    """A model cannot be mirrored yet, independently of its source revision."""

    def __init__(self, code):
        self.code = code
        super().__init__(code)


def _safe_path(path):
    if not isinstance(path, str) or not SAFE_PATH.fullmatch(path):
        return False
    parts = path.replace('\\', '/').split('/')
    return not path.startswith('/') and all(part not in ('', '.', '..') for part in parts)


def _ensure_import_ready(import_job):
    if import_job.status != ImportJob.Status.SUCCEEDED or not import_job.gui_model_version_id:
        raise ModelFileSyncPrerequisiteError('model_import_not_ready')


def _validate_source(import_job, source_ref):
    _ensure_import_ready(import_job)
    if import_job.provider == ProviderDataset.Provider.HUGGINGFACE:
        if source_ref != import_job.revision or not HF_REVISION.fullmatch(source_ref):
            raise ValidationError({'source_ref': 'Use the exact imported Hugging Face commit.'})
    elif import_job.provider == ProviderDataset.Provider.KAGGLE:
        if not KAGGLE_REF.fullmatch(source_ref or '') or not source_ref.startswith(import_job.provider_model_id + '/'):
            raise ValidationError({'source_ref': 'Use owner/model/framework/variation/version.'})
    else:
        raise ValidationError({'provider': 'Unsupported provider.'})


def create_model_file_sync_job(payload):
    if not isinstance(payload, dict):
        raise ValidationError('The request body must be an object.')
    request_key = payload.get('request_key')
    if not isinstance(request_key, str) or not 1 <= len(request_key.strip()) <= 255:
        raise ValidationError({'request_key': 'A request key is required.'})
    request_key = request_key.strip()
    try:
        import_job = ModelImportJob.objects.get(pk=payload.get('import_job_id'))
    except (ModelImportJob.DoesNotExist, ValueError, TypeError):
        raise ValidationError({'import_job_id': 'Model metadata job not found.'}) from None
    source_ref = payload.get('source_ref')
    _validate_source(import_job, source_ref)
    paths = payload.get('selected_paths')
    if not isinstance(paths, list) or not 1 <= len(paths) <= min(settings.IMPORT_MAX_FILES, 50):
        raise ValidationError({'selected_paths': 'Select between one and fifty files.'})
    if any(not _safe_path(path) for path in paths) or len(set(paths)) != len(paths):
        raise ValidationError({'selected_paths': 'Paths must be unique, safe relative file names.'})
    attributes = {
        'import_job': import_job, 'source_ref': source_ref,
        'selected_paths': paths,
    }
    with transaction.atomic():
        existing = ModelFileSyncJob.objects.select_for_update().filter(request_key=request_key).first()
        if existing:
            if existing.import_job_id != import_job.pk or existing.source_ref != source_ref or existing.selected_paths != paths:
                raise ValidationError({'request_key': 'Request key was reused with different files.'})
            return existing, False
        if ImportJob.objects.filter(request_key=request_key).exists() or ModelImportJob.objects.filter(request_key=request_key).exists():
            raise ValidationError({'request_key': 'Request key is already in use.'})
        try:
            with transaction.atomic():
                return ModelFileSyncJob.objects.create(request_key=request_key, **attributes), True
        except IntegrityError:
            existing = ModelFileSyncJob.objects.get(request_key=request_key)
            if existing.import_job_id != import_job.pk or existing.source_ref != source_ref or existing.selected_paths != paths:
                raise ValidationError({'request_key': 'Request key was reused with different files.'}) from None
            return existing, False


def retry_model_file_sync_job(job_id):
    """Explicit staff-requested retry, retaining verified per-file checkpoints."""
    with transaction.atomic():
        job = ModelFileSyncJob.objects.select_for_update().get(pk=job_id)
        if job.status == ImportJob.Status.QUEUED:
            return job, False, job.status
        if job.status not in (ImportJob.Status.FAILED, ImportJob.Status.CANCELLED):
            raise ProviderImportError('MODEL_FILE_RETRY_NOT_ALLOWED')
        previous_status = job.status
        job.status = ImportJob.Status.QUEUED
        job.error_code = job.error_message = ''
        job.current_file = ''
        job.handoff_started_at = None
        job.lease_token = ''
        job.lease_expires_at = None
        job.finished_at = None
        job.save(update_fields=[
            'status', 'error_code', 'error_message', 'current_file',
            'handoff_started_at', 'lease_token', 'lease_expires_at', 'finished_at',
        ])
        return job, True, previous_status


def cancel_model_file_sync_job(job_id):
    """Fence an active worker before it can checkpoint or hand off files."""
    with transaction.atomic():
        job = ModelFileSyncJob.objects.select_for_update().get(pk=job_id)
        if job.status == ImportJob.Status.CANCELLED:
            return job, False, job.status
        if job.status not in (ImportJob.Status.QUEUED, ImportJob.Status.RUNNING) or job.handoff_started_at:
            raise ProviderImportError('MODEL_FILE_CANCEL_NOT_ALLOWED')
        previous_status = job.status
        job.status = ImportJob.Status.CANCELLED
        job.lease_token = ''
        job.lease_expires_at = None
        job.current_file = ''
        job.finished_at = timezone.now()
        job.save(update_fields=['status', 'lease_token', 'lease_expires_at', 'current_file', 'finished_at'])
        return job, True, previous_status


def _role(path):
    name = PurePosixPath(path).name.lower()
    if name.endswith(('.safetensors', '.bin', '.pt', '.pth', '.h5', '.gguf', '.onnx')):
        return 'weights'
    if name in ('readme.md', 'model_card.md'):
        return 'card'
    if 'tokenizer' in name or name.startswith('vocab'):
        return 'tokenizer'
    if 'config' in name:
        return 'config'
    return 'other'


def _file_info(path, size):
    if not _safe_path(path):
        raise ProviderImportError('PROVIDER_RESPONSE_INVALID')
    try:
        size = int(size)
    except (TypeError, ValueError):
        raise ProviderImportError('PROVIDER_FILE_SIZE_UNKNOWN') from None
    if size < 0:
        raise ProviderImportError('PROVIDER_FILE_SIZE_UNKNOWN')
    return {'path': path, 'byte_size': size, 'role': _role(path)}


def list_model_file_sources(import_job):
    """List pinned sources that an administrator can preview and select."""
    _ensure_import_ready(import_job)
    if import_job.provider == ProviderDataset.Provider.HUGGINGFACE:
        _validate_source(import_job, import_job.revision)
        return [{'source_ref': import_job.revision, 'label': import_job.revision}]
    if import_job.provider != ProviderDataset.Provider.KAGGLE:
        raise ValidationError({'provider': 'Unsupported provider.'})

    try:
        card = KaggleProvider()._api().model_get(import_job.provider_model_id)
        if getattr(card, 'is_private', False) is True or getattr(card, 'isPrivate', False) is True:
            raise ProviderImportError('MODEL_RESTRICTED')
    except ProviderImportError:
        raise
    except Exception as exc:
        status = getattr(getattr(exc, 'response', None), 'status_code', getattr(exc, 'status', None))
        code = 'PROVIDER_AUTH_REQUIRED' if status in (401, 403) else 'MODEL_NOT_FOUND' if status == 404 else 'PROVIDER_RATE_LIMITED' if status == 429 else 'PROVIDER_UNAVAILABLE'
        raise ProviderImportError(code) from exc

    sources = {}
    for instance in getattr(card, 'instances', None) or ():
        raw_url = getattr(instance, 'url', '') or ''
        version = getattr(instance, 'version_number', None)
        if not isinstance(raw_url, str) or not isinstance(version, int) or isinstance(version, bool) or version < 1:
            continue
        parsed = urlparse(raw_url)
        parts = parsed.path.strip('/').split('/')
        if parsed.scheme != 'https' or parsed.hostname not in ('kaggle.com', 'www.kaggle.com') or len(parts) != 5 or parts[0] != 'models':
            continue
        source_ref = '/'.join(parts[1:]) + f'/{version}'
        if not KAGGLE_REF.fullmatch(source_ref) or not source_ref.startswith(import_job.provider_model_id + '/'):
            continue
        sources[source_ref] = {
            'source_ref': source_ref,
            'label': f'{parts[3]} · {parts[4]} · v{version}',
        }
    if not sources:
        raise ProviderImportError('NO_MODEL_VERSIONS')
    return sorted(sources.values(), key=lambda item: item['label'].casefold())


def preview_unimported_model(provider, model_id, source_ref=''):
    """Read-only provider preview used before an administrator confirms an import."""
    from .model_imports import MODEL_ID_RE, discover_huggingface_model, discover_kaggle_model
    if provider not in ProviderDataset.Provider.values or not isinstance(model_id, str) or not MODEL_ID_RE.fullmatch(model_id) or '..' in model_id:
        raise ValidationError({'provider_model_id': 'Use a supported owner/model identifier.'})
    snapshot = discover_huggingface_model(model_id) if provider == 'huggingface' else discover_kaggle_model(model_id)
    candidate = SimpleNamespace(provider=provider, provider_model_id=model_id, revision=snapshot.revision,
                                status=ImportJob.Status.SUCCEEDED, gui_model_version_id=1)
    sources = list_model_file_sources(candidate)
    if provider == 'huggingface':
        source_ref = snapshot.revision
    elif not source_ref and sources:
        source_ref = sources[0]['source_ref']
    if source_ref and source_ref not in {item['source_ref'] for item in sources}:
        raise ValidationError({'source_ref': 'Choose an available model variation.'})
    files = preview_model_files(candidate, source_ref) if source_ref else None
    return {'metadata': snapshot.metadata, 'revision': snapshot.revision,
            'sources': sources, 'preview': files}


def preview_model_files(import_job, source_ref):
    _validate_source(import_job, source_ref)
    files = []
    if import_job.provider == ProviderDataset.Provider.HUGGINGFACE:
        try:
            info = HfApi(token=settings.HF_TOKEN or None).model_info(
                import_job.provider_model_id, revision=source_ref, files_metadata=True,
            )
            if getattr(info, 'gated', False) or getattr(info, 'private', False):
                raise ProviderImportError('MODEL_RESTRICTED')
            for sibling in info.siblings or ():
                path = getattr(sibling, 'rfilename', '')
                if path:
                    size = getattr(sibling, 'size', None)
                    if size is None:
                        size = getattr(getattr(sibling, 'lfs', None), 'size', None)
                    item = _file_info(path, size)
                    if item['byte_size']:
                        lfs = getattr(sibling, 'lfs', None)
                        source_sha = lfs.get('sha256') if isinstance(lfs, dict) else getattr(lfs, 'sha256', None)
                        if isinstance(source_sha, str) and SHA256.fullmatch(source_sha):
                            item['source_sha256'] = source_sha
                        files.append(item)
        except ProviderImportError:
            raise
        except Exception as exc:
            status = getattr(getattr(exc, 'response', None), 'status_code', None)
            code = 'PROVIDER_AUTH_REQUIRED' if status in (401, 403) else 'MODEL_NOT_FOUND' if status == 404 else 'PROVIDER_RATE_LIMITED' if status == 429 else 'PROVIDER_UNAVAILABLE'
            raise ProviderImportError(code) from exc
    else:
        api = KaggleProvider()._api()
        page_token = None
        try:
            card = api.model_get(import_job.provider_model_id)
            if getattr(card, 'is_private', False) is True or getattr(card, 'isPrivate', False) is True:
                raise ProviderImportError('MODEL_RESTRICTED')
            while True:
                page = api.model_instance_version_files(source_ref, page_token=page_token, page_size=200)
                for item in getattr(page, 'files', ()) or ():
                    path = getattr(item, 'name', '')
                    size = getattr(item, 'total_bytes', None) or getattr(item, 'size', None)
                    files.append(_file_info(path, size))
                next_token = getattr(page, 'next_page_token', None)
                if not next_token:
                    break
                if next_token == page_token:
                    raise ProviderImportError('PROVIDER_RESPONSE_INVALID')
                page_token = next_token
                if len(files) > 1000:
                    raise ProviderImportError('IMPORT_FILE_LIMIT_EXCEEDED')
        except ProviderImportError:
            raise
        except Exception as exc:
            status = getattr(getattr(exc, 'response', None), 'status_code', getattr(exc, 'status', None))
            code = 'PROVIDER_AUTH_REQUIRED' if status in (401, 403) else 'PROVIDER_UNAVAILABLE'
            raise ProviderImportError(code) from exc
    if not files:
        raise ProviderImportError('NO_MODEL_FILES')
    if len(files) > 1000:
        raise ProviderImportError('IMPORT_LIMIT_EXCEEDED')
    if import_job.provider == ProviderDataset.Provider.KAGGLE and (
        len(files) > settings.IMPORT_MAX_FILES
        or sum(item['byte_size'] for item in files) > settings.IMPORT_MAX_BYTES
    ):
        raise ProviderImportError('IMPORT_LIMIT_EXCEEDED')
    return {
        'source_ref': source_ref, 'files': files,
        'total_bytes': sum(item['byte_size'] for item in files),
        'max_selected_files': min(settings.IMPORT_MAX_FILES, 50),
    }


def _checksum(path):
    digest = hashlib.sha256()
    size = 0
    with open(path, 'rb') as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def _hf_chunks(repo_id, path, revision, expected_size):
    """Read a pinned Hugging Face file without caching it on worker disk."""
    url = hf_hub_url(repo_id, filename=path, revision=revision)
    headers = {'Accept-Encoding': 'identity'}
    if settings.HF_TOKEN:
        headers['Authorization'] = f'Bearer {settings.HF_TOKEN}'
    try:
        with requests.get(url, headers=headers, stream=True,
                          timeout=(10, settings.PROVIDER_HTTP_TIMEOUT)) as response:
            response.raise_for_status()
            size = 0
            for chunk in response.iter_content(chunk_size=STREAM_CHUNK_BYTES):
                if not chunk:
                    continue
                size += len(chunk)
                if size > expected_size or size > settings.IMPORT_MAX_BYTES:
                    raise ProviderImportError('PROVIDER_FILE_SIZE_CHANGED')
                yield chunk
            if size != expected_size:
                raise ProviderImportError('PROVIDER_FILE_SIZE_CHANGED')
    except requests.RequestException as exc:
        # A redirected URL can contain a signed credential. Never include it
        # in job errors or logs.
        raise ProviderImportError('PROVIDER_DOWNLOAD_FAILED') from exc


def _stream_hf_to_s3(client, repo_id, path, revision, file_info, bucket, prefix, assert_active):
    """Bounded-memory upload; never complete S3 until source bytes match SHA-256."""
    expected_size = file_info['byte_size']
    expected_sha = file_info.get('source_sha256')
    if not expected_sha:
        # Git (non-LFS) files have no upstream SHA-256. A first pass computes
        # it without disk; the second pass verifies the bytes before commit.
        first_pass = hashlib.sha256()
        for chunk in _hf_chunks(repo_id, path, revision, expected_size):
            assert_active()
            first_pass.update(chunk)
        expected_sha = first_pass.hexdigest()
    key = (prefix + hashlib.sha256(path.encode()).hexdigest()[:12] + '-'
           + expected_sha[:12] + '-' + PurePosixPath(path).name[:120])
    digest = hashlib.sha256()
    buffer = bytearray()
    upload_id = None
    completed = False
    parts = []
    try:
        if expected_size > S3_PART_BYTES:
            assert_active()
            upload_id = client.create_multipart_upload(
                Bucket=bucket, Key=key, Metadata={'sha256': expected_sha},
            )['UploadId']
        for chunk in _hf_chunks(repo_id, path, revision, expected_size):
            assert_active()
            digest.update(chunk)
            buffer.extend(chunk)
            if upload_id and len(buffer) >= S3_PART_BYTES:
                assert_active()
                part = client.upload_part(
                    Bucket=bucket, Key=key, UploadId=upload_id,
                    PartNumber=len(parts) + 1, Body=bytes(buffer),
                )
                parts.append({'PartNumber': len(parts) + 1, 'ETag': part['ETag']})
                buffer.clear()
        if digest.hexdigest() != expected_sha:
            raise ProviderImportError('PROVIDER_CHECKSUM_MISMATCH')
        assert_active()
        if upload_id:
            if buffer:
                part = client.upload_part(
                    Bucket=bucket, Key=key, UploadId=upload_id,
                    PartNumber=len(parts) + 1, Body=bytes(buffer),
                )
                parts.append({'PartNumber': len(parts) + 1, 'ETag': part['ETag']})
            assert_active()
            client.complete_multipart_upload(
                Bucket=bucket, Key=key, UploadId=upload_id,
                MultipartUpload={'Parts': parts},
            )
            completed = True
        else:
            client.put_object(Bucket=bucket, Key=key, Body=bytes(buffer),
                              Metadata={'sha256': expected_sha})
            completed = True
        head = client.head_object(Bucket=bucket, Key=key)
        if head.get('ContentLength') != expected_size:
            raise ProviderImportError('S3_SIZE_MISMATCH')
        if (head.get('Metadata') or {}).get('sha256') != expected_sha:
            raise ProviderImportError('S3_CHECKSUM_MISMATCH')
    except ProviderImportError:
        raise
    except Exception as exc:
        raise ProviderImportError('S3_UPLOAD_FAILED') from exc
    finally:
        if upload_id and not completed:
            try:
                client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
            except Exception:
                # The operator cleanup command also finds abandoned uploads.
                pass
    return expected_sha, expected_size, key


def _ensure_temp_space(directory, expected_bytes):
    """Reserve room for a download plus its transient/extracted copy."""
    required = expected_bytes * 2 + settings.MODEL_SYNC_MIN_FREE_BYTES
    if shutil.disk_usage(directory).free < required:
        raise ProviderImportError('MODEL_TEMP_SPACE_INSUFFICIENT')


def _kaggle_members(archive_path, paths, directory, expected_sizes=None):
    """Extract only selected regular files; never use Kaggle's extractall option."""
    extracted = {}
    with tarfile.open(archive_path, 'r:gz') as archive:
        members = [member for member in archive.getmembers() if member.isfile()]
        for path in paths:
            matches = [
                member for member in members
                if member.name.removeprefix('./') == path or member.name.removeprefix('./').endswith('/' + path)
            ]
            if len(matches) != 1 or not _safe_path(matches[0].name.removeprefix('./')):
                raise ProviderImportError('PROVIDER_FILE_MISSING', f'Kaggle file: {path}')
            member = matches[0]
            if member.size > settings.IMPORT_MAX_BYTES:
                raise ProviderImportError('IMPORT_BYTE_LIMIT_EXCEEDED')
            if expected_sizes is not None and member.size != expected_sizes[path]:
                raise ProviderImportError('PROVIDER_FILE_SIZE_CHANGED')
            source = archive.extractfile(member)
            if source is None:
                raise ProviderImportError('PROVIDER_FILE_MISSING', f'Kaggle file: {path}')
            target = os.path.join(directory, hashlib.sha256(path.encode()).hexdigest())
            with source, open(target, 'wb') as output:
                remaining = member.size
                while remaining:
                    chunk = source.read(min(1024 * 1024, remaining))
                    if not chunk:
                        raise ProviderImportError('PROVIDER_DOWNLOAD_FAILED', f'Kaggle file: {path}')
                    output.write(chunk)
                    remaining -= len(chunk)
            extracted[path] = target
    return extracted


def recover_stale_model_file_sync_jobs():
    """Requeue abandoned transfers; never take a lease still held by a worker."""
    now = timezone.now()
    stale = ModelFileSyncJob.objects.filter(status=ImportJob.Status.RUNNING).filter(
        Q(lease_expires_at__lt=now) | Q(lease_expires_at__isnull=True)
    ).values_list('pk', flat=True)[:50]
    recovered = 0
    for job_id in stale:
        with transaction.atomic():
            job = ModelFileSyncJob.objects.select_for_update().get(pk=job_id)
            if job.status != ImportJob.Status.RUNNING or (job.lease_expires_at and job.lease_expires_at >= timezone.now()):
                continue
            handoff_unknown = bool(job.handoff_started_at)
            job.status = ImportJob.Status.FAILED if handoff_unknown or job.attempt_count >= MAX_RECOVERY_ATTEMPTS else ImportJob.Status.QUEUED
            job.error_code = 'HANDOFF_STATE_UNKNOWN' if handoff_unknown else 'WORKER_LEASE_EXPIRED'
            job.error_message = ('Check whether the GUI accepted the handoff before retrying.' if handoff_unknown
                                 else 'Worker stopped before completing the transfer.')
            job.lease_token = ''
            job.lease_expires_at = None
            job.finished_at = timezone.now() if job.status == ImportJob.Status.FAILED else None
            job.save(update_fields=['status', 'error_code', 'error_message', 'lease_token', 'lease_expires_at', 'finished_at'])
            recovered += 1
    return recovered


@contextmanager
def _lease_heartbeat(job_id, token):
    stop = threading.Event()

    def renew():
        close_old_connections()
        try:
            while not stop.wait(HEARTBEAT_SECONDS):
                now = timezone.now()
                try:
                    updated = ModelFileSyncJob.objects.filter(
                        pk=job_id, status=ImportJob.Status.RUNNING, lease_token=token,
                    ).update(heartbeat_at=now, lease_expires_at=now + timedelta(seconds=LEASE_SECONDS))
                    if not updated:
                        break
                except Exception:
                    # The next heartbeat can recover from a temporary DB outage;
                    # the final state update is fenced by the same lease token.
                    close_old_connections()
        finally:
            close_old_connections()

    thread = threading.Thread(target=renew, name='model-file-lease', daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=1)


def _verified_completed_files(job, available, client, prefix):
    """Trust a checkpoint only when its existing S3 object still matches it."""
    verified = {}
    for item in job.manifest:
        path = item.get('path')
        if path not in job.selected_paths or path not in available or path in verified:
            continue
        path_hash = hashlib.sha256(path.encode()).hexdigest()[:12]
        legacy_key = prefix + path_hash + '-' + PurePosixPath(path).name
        content_key = prefix + path_hash + '-' + item['sha256'][:12] + '-' + PurePosixPath(path).name[:120] if item.get('sha256') else ''
        key = item.get('object_key')
        if (item.get('bucket') != settings.IMPORT_QUARANTINE_BUCKET or key not in (legacy_key, content_key)
                or item.get('byte_size') != available[path]['byte_size'] or not item.get('sha256')):
            continue
        try:
            head = client.head_object(Bucket=settings.IMPORT_QUARANTINE_BUCKET, Key=key)
        except ClientError as exc:
            if exc.response.get('Error', {}).get('Code') in ('404', 'NoSuchKey', 'NotFound'):
                continue
            raise ProviderImportError('S3_VERIFY_FAILED') from exc
        except Exception as exc:
            raise ProviderImportError('S3_VERIFY_FAILED') from exc
        if (head.get('ContentLength') == item['byte_size']
                and (head.get('Metadata') or {}).get('sha256') == item['sha256']):
            verified[path] = item
    return verified


def _save_checkpoint(job_id, token, manifest):
    updated = ModelFileSyncJob.objects.filter(
        pk=job_id, status=ImportJob.Status.RUNNING, lease_token=token,
        lease_expires_at__gt=timezone.now(),
    ).update(manifest=manifest, current_file='')
    if not updated:
        raise ProviderImportError('WORKER_LEASE_LOST')


def _assert_worker_active(job_id, token):
    if not ModelFileSyncJob.objects.filter(
        pk=job_id, status=ImportJob.Status.RUNNING, lease_token=token,
        lease_expires_at__gt=timezone.now(),
    ).exists():
        raise ProviderImportError('WORKER_LEASE_LOST')


def process_model_file_sync_job(job_id):
    with transaction.atomic():
        job = ModelFileSyncJob.objects.select_for_update().select_related('import_job').get(pk=job_id)
        if job.status == ImportJob.Status.SUCCEEDED:
            return job
        if job.status != ImportJob.Status.QUEUED:
            raise ProviderImportError('IMPORT_NOT_QUEUED')
        token = str(uuid.uuid4())
        now = timezone.now()
        job.status = ImportJob.Status.RUNNING
        job.attempt_count += 1
        job.started_at = now
        job.finished_at = None
        job.heartbeat_at = now
        job.lease_token = token
        job.lease_expires_at = now + timedelta(seconds=LEASE_SECONDS)
        job.handoff_started_at = None
        job.current_file = ''
        job.error_code = job.error_message = ''
        job.save(update_fields=[
            'status', 'attempt_count', 'started_at', 'finished_at', 'heartbeat_at',
            'lease_token', 'lease_expires_at', 'handoff_started_at', 'current_file',
            'error_code', 'error_message',
        ])
    with _lease_heartbeat(job.pk, token):
        try:
            source = job.import_job
            if not settings.IMPORT_QUARANTINE_BUCKET:
                raise ProviderImportError('QUARANTINE_BUCKET_NOT_CONFIGURED')
            preview = preview_model_files(source, job.source_ref)
            available = {item['path']: item for item in preview['files']}
            if any(path not in available for path in job.selected_paths):
                raise ProviderImportError('PROVIDER_FILE_MISSING')
            if sum(available[path]['byte_size'] for path in job.selected_paths) > settings.IMPORT_MAX_BYTES:
                raise ProviderImportError('IMPORT_BYTE_LIMIT_EXCEEDED')
            updated = ModelFileSyncJob.objects.filter(
                pk=job.pk, status=ImportJob.Status.RUNNING, lease_token=token,
                lease_expires_at__gt=timezone.now(),
            ).update(total_bytes=sum(available[path]['byte_size'] for path in job.selected_paths))
            if not updated:
                raise ProviderImportError('WORKER_LEASE_LOST')
            client = _storage_client()
            prefix = f'model-imports/{source.provider}/{hashlib.sha256(job.request_key.encode()).hexdigest()}/'
            completed = _verified_completed_files(job, available, client, prefix)
            manifest = [completed[path] for path in job.selected_paths if path in completed]
            _save_checkpoint(job.pk, token, manifest)
            pending = [path for path in job.selected_paths if path not in completed]
            temp_context = (tempfile.TemporaryDirectory(prefix='datahub-model-')
                            if pending and source.provider == ProviderDataset.Provider.KAGGLE
                            else nullcontext(None))
            with temp_context as directory:
                paths = {}
                if pending and source.provider == ProviderDataset.Provider.KAGGLE:
                    _ensure_temp_space(directory, sum(item['byte_size'] for item in preview['files']))
                    try:
                        archive = KaggleProvider()._api().model_instance_version_download(
                            job.source_ref, path=directory, force=True, quiet=True, untar=False,
                        )
                        if os.path.getsize(archive) > settings.IMPORT_MAX_BYTES:
                            raise ProviderImportError('IMPORT_BYTE_LIMIT_EXCEEDED')
                        paths = _kaggle_members(
                            archive, pending, directory,
                            {name: available[name]['byte_size'] for name in pending},
                        )
                    except ProviderImportError:
                        raise
                    except Exception as exc:
                        status = getattr(getattr(exc, 'response', None), 'status_code', getattr(exc, 'status', None))
                        raise ProviderImportError('PROVIDER_DOWNLOAD_FAILED', f'Kaggle upstream HTTP {status or "error"}') from exc
                for path in pending:
                    updated = ModelFileSyncJob.objects.filter(
                        pk=job.pk, status=ImportJob.Status.RUNNING, lease_token=token,
                        lease_expires_at__gt=timezone.now(),
                    ).update(current_file=path)
                    if not updated:
                        raise ProviderImportError('WORKER_LEASE_LOST')
                    if source.provider == ProviderDataset.Provider.HUGGINGFACE:
                        digest, size, key = _stream_hf_to_s3(
                            client, source.provider_model_id, path, job.source_ref,
                            available[path], settings.IMPORT_QUARANTINE_BUCKET, prefix,
                            lambda: _assert_worker_active(job.pk, token),
                        )
                    else:
                        local_path = paths[path]
                        digest, size = _checksum(local_path)
                        if size != available[path]['byte_size']:
                            raise ProviderImportError('PROVIDER_FILE_SIZE_CHANGED')
                        key = (prefix + hashlib.sha256(path.encode()).hexdigest()[:12] + '-'
                               + digest[:12] + '-' + PurePosixPath(path).name[:120])
                        try:
                            client.upload_file(local_path, settings.IMPORT_QUARANTINE_BUCKET, key,
                                               ExtraArgs={'Metadata': {'sha256': digest}}, Config=TRANSFER)
                            head = client.head_object(Bucket=settings.IMPORT_QUARANTINE_BUCKET, Key=key)
                            if head.get('ContentLength') != size:
                                raise ProviderImportError('S3_SIZE_MISMATCH')
                            if (head.get('Metadata') or {}).get('sha256') != digest:
                                raise ProviderImportError('S3_CHECKSUM_MISMATCH')
                        except ProviderImportError:
                            raise
                        except Exception as exc:
                            raise ProviderImportError('S3_UPLOAD_FAILED') from exc
                    completed[path] = {
                        'path': path, 'role': available[path]['role'],
                        'bucket': settings.IMPORT_QUARANTINE_BUCKET, 'object_key': key,
                        'byte_size': size, 'sha256': digest, 'media_type': 'application/octet-stream',
                    }
                    manifest = [completed[name] for name in job.selected_paths if name in completed]
                    _save_checkpoint(job.pk, token, manifest)
            now = timezone.now()
            updated = ModelFileSyncJob.objects.filter(
                pk=job.pk, status=ImportJob.Status.RUNNING, lease_token=token, lease_expires_at__gt=now,
            ).update(handoff_started_at=now, current_file='')
            if not updated:
                raise ProviderImportError('WORKER_LEASE_LOST')
            snapshot = ModelSnapshot(source.provider, source.provider_model_id, source.revision, source.metadata)
            _send_gui(source, snapshot, artifacts=manifest, request_key=job.request_key)
            now = timezone.now()
            updated = ModelFileSyncJob.objects.filter(
                pk=job.pk, status=ImportJob.Status.RUNNING, lease_token=token, lease_expires_at__gt=now,
            ).update(status=ImportJob.Status.SUCCEEDED, finished_at=now, lease_token='', lease_expires_at=None)
            if not updated:
                raise ProviderImportError('WORKER_LEASE_LOST')
        except Exception as exc:
            if isinstance(exc, ProviderImportError) and exc.code == 'WORKER_LEASE_LOST':
                job.refresh_from_db()
                if job.status == ImportJob.Status.CANCELLED:
                    return job
            ModelFileSyncJob.objects.filter(
                pk=job.pk, status=ImportJob.Status.RUNNING, lease_token=token,
            ).update(
                status=ImportJob.Status.FAILED,
                error_code=exc.code if isinstance(exc, ProviderImportError) else 'IMPORT_FAILED',
                error_message=str(exc)[:2000], finished_at=timezone.now(),
                lease_token='', lease_expires_at=None,
            )
            if isinstance(exc, ProviderImportError):
                raise
            raise ProviderImportError('IMPORT_FAILED') from exc
    job.refresh_from_db()
    return job
