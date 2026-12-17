"""Conservative cleanup of orphaned model staging objects.

Only objects under a terminal job's unique prefix are eligible. Checkpoints and
GUI artifact references are retained even if the transfer itself failed.
"""

import hashlib
from datetime import timedelta

from django.conf import settings
from django.db import connection, transaction
from django.utils import timezone

from .models import ImportJob, ModelFileSyncJob
from .runner import _storage_client


TERMINAL_STATUSES = (
    ImportJob.Status.SUCCEEDED, ImportJob.Status.FAILED, ImportJob.Status.CANCELLED,
)


def _gui_referenced_keys(bucket, prefix):
    # The GUI and connector intentionally use the same database. If the GUI
    # schema is absent or unreadable, let the query fail: deletion must stop.
    with connection.cursor() as cursor:
        cursor.execute(
            'SELECT s3_key FROM model_catalog_modelartifact '
            'WHERE s3_bucket = %s AND s3_key LIKE %s',
            [bucket, prefix + '%'],
        )
        return {row[0] for row in cursor.fetchall()}


def _prefix(job):
    digest = hashlib.sha256(job.request_key.encode()).hexdigest()
    return f'model-imports/{job.import_job.provider}/{digest}/'


def cleanup_model_staging(*, older_than_days=7, execute=False, include_multipart=False, max_items=100):
    """Return a report; change S3 only with execute=True.

    A bounded scan is intentional: operators can repeat the command. Even
    failed/cancelled checkpoints remain protected for a later explicit retry.
    """
    if older_than_days < 1 or max_items < 1:
        raise ValueError('older_than_days and max_items must be positive')
    if not settings.IMPORT_QUARANTINE_BUCKET:
        raise ValueError('IMPORT_QUARANTINE_BUCKET is required')
    cutoff = timezone.now() - timedelta(days=older_than_days)
    bucket = settings.IMPORT_QUARANTINE_BUCKET
    client = _storage_client()
    report = {'scanned_jobs': 0, 'orphan_objects': 0, 'incomplete_uploads': 0,
              'deleted_objects': 0, 'aborted_uploads': 0, 'dry_run': not execute}
    job_ids = list(ModelFileSyncJob.objects.filter(
        status__in=TERMINAL_STATUSES, finished_at__lt=cutoff,
    ).order_by('finished_at').values_list('pk', flat=True)[:max_items])
    for job_id in job_ids:
        with transaction.atomic():
            job = ModelFileSyncJob.objects.select_for_update().select_related('import_job').get(pk=job_id)
            if job.status not in TERMINAL_STATUSES or not job.finished_at or job.finished_at >= cutoff:
                continue
            prefix = _prefix(job)
            protected = {item.get('object_key') for item in job.manifest
                         if isinstance(item, dict) and item.get('bucket') == bucket}
            protected.update(_gui_referenced_keys(bucket, prefix))
            report['scanned_jobs'] += 1
            for page in client.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=prefix):
                for item in page.get('Contents', ()):
                    key = item['Key']
                    if not key.startswith(prefix) or key in protected or item['LastModified'] >= cutoff:
                        continue
                    report['orphan_objects'] += 1
                    if execute:
                        client.delete_object(Bucket=bucket, Key=key)
                        report['deleted_objects'] += 1
            if include_multipart:
                for page in client.get_paginator('list_multipart_uploads').paginate(Bucket=bucket, Prefix=prefix):
                    for upload in page.get('Uploads', ()):
                        if not upload['Key'].startswith(prefix) or upload['Initiated'] >= cutoff:
                            continue
                        report['incomplete_uploads'] += 1
                        if execute:
                            client.abort_multipart_upload(
                                Bucket=bucket, Key=upload['Key'], UploadId=upload['UploadId'],
                            )
                            report['aborted_uploads'] += 1
    return report
