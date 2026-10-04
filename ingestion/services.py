import json
import re

from django.core.exceptions import ValidationError
from django.db import IntegrityError, transaction

from .models import ImportJob, ProviderDataset


PROVIDER_ID_RE = re.compile(r'^[A-Za-z0-9._/-]{1,500}$')


def _required_string(payload, field, max_length):
    value = payload.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ValidationError({field: 'This field is required.'})
    value = value.strip()
    if len(value) > max_length:
        raise ValidationError({field: 'This value is too long.'})
    return value


def create_import_job(payload):
    if not isinstance(payload, dict):
        raise ValidationError('The request body must be a JSON object.')
    request_key = _required_string(payload, 'request_key', 255)
    provider = _required_string(payload, 'provider', 20).lower()
    if provider not in ProviderDataset.Provider.values:
        raise ValidationError({'provider': 'Unsupported provider.'})
    provider_dataset_id = _required_string(payload, 'provider_dataset_id', 500)
    if not PROVIDER_ID_RE.fullmatch(provider_dataset_id) or '..' in provider_dataset_id:
        raise ValidationError({'provider_dataset_id': 'Invalid provider dataset ID.'})
    try:
        owner_user_id = int(payload.get('owner_user_id'))
    except (TypeError, ValueError) as exc:
        raise ValidationError({'owner_user_id': 'A positive integer is required.'}) from exc
    if owner_user_id < 1:
        raise ValidationError({'owner_user_id': 'A positive integer is required.'})

    metadata = payload.get('metadata')
    if metadata is None:
        metadata = {}
    if not isinstance(metadata, dict):
        raise ValidationError({'metadata': 'An object is required.'})

    with transaction.atomic():
        existing = ImportJob.objects.select_for_update().filter(request_key=request_key).first()
        if existing:
            if (
                existing.provider_dataset.provider != provider
                or existing.provider_dataset.provider_dataset_id != provider_dataset_id
                or existing.owner_user_id != owner_user_id
            ):
                raise ValidationError({'request_key': 'The key is already used for another import.'})
            return existing, False

        provider_dataset, _ = ProviderDataset.objects.update_or_create(
            provider=provider,
            provider_dataset_id=provider_dataset_id,
            defaults={
                'revision': str(payload.get('revision') or '')[:255],
                'source_url': str(payload.get('source_url') or '')[:2000],
                'license': str(payload.get('license') or '')[:255],
                'metadata': metadata,
            },
        )
        try:
            job = ImportJob.objects.create(
                request_key=request_key,
                provider_dataset=provider_dataset,
                owner_user_id=owner_user_id,
            )
        except IntegrityError:
            job = ImportJob.objects.select_related('provider_dataset').get(request_key=request_key)
        return job, True
