"""Metadata-only model discovery and durable job processing."""

import hashlib
import hmac
import json
import re
import time
from dataclasses import dataclass
from urllib.parse import quote

import requests
from django.conf import settings
from django.core.exceptions import ValidationError
from django.db import IntegrityError, transaction
from django.utils import timezone

from .models import ImportJob, ModelImportJob, ProviderDataset
from .providers import KaggleProvider, ProviderImportError


MODEL_ID_RE = re.compile(r'^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$')


@dataclass(frozen=True)
class ModelSnapshot:
    provider: str
    model_id: str
    revision: str
    metadata: dict


def create_model_import_job(payload):
    if not isinstance(payload, dict):
        raise ValidationError('The request body must be an object.')
    request_key = payload.get('request_key')
    provider = payload.get('provider')
    model_id = payload.get('provider_model_id')
    if not isinstance(request_key, str) or not 1 <= len(request_key.strip()) <= 255:
        raise ValidationError({'request_key': 'A request key is required.'})
    request_key = request_key.strip()
    if provider not in ProviderDataset.Provider.values:
        raise ValidationError({'provider': 'Unsupported provider.'})
    if not isinstance(model_id, str) or not MODEL_ID_RE.fullmatch(model_id) or '..' in model_id:
        raise ValidationError({'provider_model_id': 'Use owner/model format.'})
    try:
        owner_id = int(payload.get('owner_user_id'))
    except (TypeError, ValueError):
        raise ValidationError({'owner_user_id': 'A positive integer is required.'}) from None
    if owner_id < 1:
        raise ValidationError({'owner_user_id': 'A positive integer is required.'})
    source_ref = payload.get('source_ref') or ''
    selected_paths = payload.get('selected_paths') or []
    if not isinstance(source_ref, str) or not isinstance(selected_paths, list):
        raise ValidationError({'selected_paths': 'Invalid file selection.'})
    if bool(source_ref) != bool(selected_paths):
        raise ValidationError({'selected_paths': 'Select a source and at least one file.'})
    if any(not isinstance(path, str) for path in selected_paths):
        raise ValidationError({'selected_paths': 'File paths must be strings.'})
    if selected_paths:
        from .model_file_sync import preview_unimported_model
        preview = preview_unimported_model(provider, model_id, source_ref)['preview']
        if not preview or preview['source_ref'] != source_ref:
            raise ValidationError({'source_ref': 'The preview is stale. Preview the model again.'})
        available = {item['path'] for item in preview['files']}
        if len(selected_paths) > preview['max_selected_files'] or len(selected_paths) != len(set(selected_paths)) or any(path not in available for path in selected_paths):
            raise ValidationError({'selected_paths': 'The file selection is invalid or stale.'})
    with transaction.atomic():
        existing = ModelImportJob.objects.select_for_update().filter(request_key=request_key).first()
        if existing:
            if (existing.provider, existing.provider_model_id, existing.owner_user_id, existing.requested_source_ref, existing.selected_paths) != (provider, model_id, owner_id, source_ref, selected_paths):
                raise ValidationError({'request_key': 'The key is already used for another model import.'})
            return existing, False
        if ImportJob.objects.filter(request_key=request_key).exists():
            raise ValidationError({'request_key': 'The key is already used for a dataset import.'})
        try:
            with transaction.atomic():
                return ModelImportJob.objects.create(
                    request_key=request_key, provider=provider,
                    provider_model_id=model_id, owner_user_id=owner_id,
                    requested_source_ref=source_ref, selected_paths=selected_paths,
                ), True
        except IntegrityError:
            existing = ModelImportJob.objects.get(request_key=request_key)
            if (existing.provider, existing.provider_model_id, existing.owner_user_id, existing.requested_source_ref, existing.selected_paths) != (provider, model_id, owner_id, source_ref, selected_paths):
                raise ValidationError({'request_key': 'The key is already used for another model import.'}) from None
            return existing, False


def _bounded_strings(values, limit=40):
    if not isinstance(values, (list, tuple)):
        return []
    result = []
    seen = set()
    for item in values:
        value = str(getattr(item, 'name', item) or '').strip()[:100]
        if value and value.casefold() not in seen:
            result.append(value)
            seen.add(value.casefold())
        if len(result) >= limit:
            break
    return result


def _hf_json(model_id):
    token = settings.HF_TOKEN
    headers = {'Authorization': f'Bearer {token}'} if token else {}
    try:
        response = requests.get(
            f'https://huggingface.co/api/models/{quote(model_id, safe="/")}',
            headers=headers, timeout=(10, settings.PROVIDER_HTTP_TIMEOUT),
        )
        response.raise_for_status()
        return response.json(), headers
    except requests.HTTPError as exc:
        status = exc.response.status_code if exc.response is not None else 0
        code = 'PROVIDER_AUTH_REQUIRED' if status in (401, 403) else 'MODEL_NOT_FOUND' if status == 404 else 'PROVIDER_RATE_LIMITED' if status == 429 else 'PROVIDER_UNAVAILABLE'
        raise ProviderImportError(code) from exc
    except (requests.RequestException, ValueError) as exc:
        raise ProviderImportError('PROVIDER_UNAVAILABLE') from exc


def _hf_card(model_id, revision, headers):
    try:
        with requests.get(
            f'https://huggingface.co/{quote(model_id, safe="/")}/resolve/{quote(revision, safe="")}/README.md',
            headers=headers, stream=True, timeout=(10, settings.PROVIDER_HTTP_TIMEOUT),
        ) as response:
            if response.status_code == 404:
                return ''
            response.raise_for_status()
            chunks = []
            size = 0
            for chunk in response.iter_content(chunk_size=8192):
                size += len(chunk)
                if size > 50000:
                    break
                chunks.append(chunk)
            return b''.join(chunks).decode('utf-8', errors='replace')
    except requests.RequestException:
        return ''


def discover_huggingface_model(model_id):
    info, headers = _hf_json(model_id)
    if not isinstance(info, dict):
        raise ProviderImportError('PROVIDER_RESPONSE_INVALID')
    card_data = info.get('cardData') or {}
    if not isinstance(card_data, dict):
        card_data = {}
    revision = str(info.get('sha') or info.get('lastModified') or 'metadata')[:255]
    card = _hf_card(model_id, revision, headers)
    tags = _bounded_strings(info.get('tags') or [])
    languages = card_data.get('language') or []
    if isinstance(languages, str):
        languages = [languages]
    license_value = card_data.get('license') or ''
    if isinstance(license_value, list):
        license_value = ', '.join(str(item) for item in license_value)
    summary = str(info.get('description') or card_data.get('description') or '')[:2000]
    return ModelSnapshot('huggingface', model_id, revision, {
        'title': str(info.get('id') or model_id)[:255],
        'summary': summary,
        'model_card': card,
        'task': str(info.get('pipeline_tag') or card_data.get('pipeline_tag') or '')[:120],
        'framework': str(info.get('library_name') or card_data.get('library_name') or '')[:120],
        'modality': '', 'languages': _bounded_strings(languages, 20),
        'tags': tags, 'license': str(license_value)[:150],
    })


def discover_kaggle_model(model_id):
    api = KaggleProvider()._api()
    try:
        card = api.model_get(model_id)
    except Exception as exc:
        status = getattr(exc, 'status', None)
        code = 'PROVIDER_AUTH_REQUIRED' if status in (401, 403) else 'MODEL_NOT_FOUND' if status == 404 else 'PROVIDER_UNAVAILABLE'
        raise ProviderImportError(code) from exc
    instances = list(getattr(card, 'instances', None) or [])
    licenses = {str(getattr(instance, 'license_name', '') or '').strip() for instance in instances}
    licenses.discard('')
    frameworks = {str(getattr(instance, 'framework', '') or '').strip() for instance in instances}
    frameworks.discard('')
    description = str(getattr(card, 'description', '') or '')[:50000]
    tags = _bounded_strings(getattr(card, 'tags', None) or [])
    return ModelSnapshot('kaggle', model_id, str(getattr(card, 'id', '') or 'metadata')[:255], {
        'title': str(getattr(card, 'title', '') or model_id)[:255],
        'summary': str(getattr(card, 'subtitle', '') or '')[:2000],
        'model_card': description,
        'task': tags[0][:120] if tags else '',
        'framework': next(iter(frameworks))[:120] if len(frameworks) == 1 else '',
        'modality': '', 'languages': [], 'tags': tags,
        'license': next(iter(licenses))[:150] if len(licenses) == 1 else '',
    })


def _send_gui(job, snapshot, artifacts=None, request_key=None):
    payload = {
        'request_key': request_key or job.request_key, 'provider': snapshot.provider,
        'external_model_id': snapshot.model_id, 'revision': snapshot.revision,
        'owner_user_id': job.owner_user_id, 'metadata': snapshot.metadata,
    }
    if artifacts is not None:
        payload['artifacts'] = artifacts
    body = json.dumps(payload, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
    timestamp = str(int(time.time()))
    signature = hmac.new(settings.GUI_IMPORT_HMAC_SECRET.encode(), timestamp.encode('ascii') + b'.' + body, hashlib.sha256).hexdigest()
    try:
        response = requests.post(
            settings.GUI_MODEL_IMPORT_URL, data=body,
            headers={'Content-Type': 'application/json', 'X-DataHub-Timestamp': timestamp, 'X-DataHub-Signature': signature},
            timeout=(10, settings.PROVIDER_HTTP_TIMEOUT),
        )
        if response.status_code not in (200, 202):
            try:
                reason = response.json().get('error', '')
            except ValueError:
                reason = ''
            raise ProviderImportError('GUI_HANDOFF_REJECTED', f'GUI HTTP {response.status_code}: {reason}')
        return response.json()
    except ProviderImportError:
        raise
    except (requests.RequestException, ValueError) as exc:
        raise ProviderImportError('GUI_HANDOFF_FAILED') from exc


def process_model_import_job(job_id):
    with transaction.atomic():
        job = ModelImportJob.objects.select_for_update().get(pk=job_id)
        if job.status == ImportJob.Status.SUCCEEDED:
            return job
        if job.status != ImportJob.Status.QUEUED:
            raise ProviderImportError('IMPORT_NOT_QUEUED')
        job.status = ImportJob.Status.RUNNING
        job.attempt_count += 1
        job.started_at = timezone.now()
        job.error_code = ''
        job.error_message = ''
        job.save(update_fields=['status', 'attempt_count', 'started_at', 'error_code', 'error_message'])
    try:
        snapshot = (
            discover_huggingface_model(job.provider_model_id)
            if job.provider == 'huggingface' else discover_kaggle_model(job.provider_model_id)
        )
        if job.selected_paths and job.provider == 'huggingface' and snapshot.revision != job.requested_source_ref:
            raise ProviderImportError('MODEL_SOURCE_CHANGED')
        result = _send_gui(job, snapshot)
        with transaction.atomic():
            job.revision = snapshot.revision
            job.metadata = snapshot.metadata
            job.gui_model_id = result['model_id']
            job.gui_model_version_id = result['model_version_id']
            job.status = ImportJob.Status.SUCCEEDED
            job.finished_at = timezone.now()
            job.save(update_fields=['revision', 'metadata', 'gui_model_id', 'gui_model_version_id', 'status', 'finished_at'])
            if job.selected_paths:
                from .model_file_sync import create_model_file_sync_job
                create_model_file_sync_job({
                    'request_key': f'{job.request_key}-files', 'import_job_id': str(job.pk),
                    'source_ref': job.requested_source_ref, 'selected_paths': job.selected_paths,
                })
    except Exception as exc:
        job.status = ImportJob.Status.FAILED
        job.error_code = exc.code if isinstance(exc, ProviderImportError) else 'IMPORT_FAILED'
        job.error_message = str(exc)[:2000]
        job.finished_at = timezone.now()
        job.save(update_fields=['status', 'error_code', 'error_message', 'finished_at'])
        if isinstance(exc, ProviderImportError):
            raise
        raise ProviderImportError('IMPORT_FAILED') from exc
    return job
