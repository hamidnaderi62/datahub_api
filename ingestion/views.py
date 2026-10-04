import json

from django.conf import settings
from django.core.exceptions import ValidationError
from django.http import JsonResponse
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_GET, require_POST

from .authentication import IntegrationAuthenticationError, verify_gui_request
from .models import ImportJob
from .services import create_import_job


def _auth_error(exc):
    status = 503 if exc.code == 'integration_not_configured' else 401
    return JsonResponse({'error': exc.code}, status=status)


@csrf_exempt
@require_POST
def create_import_job_view(request):
    if len(request.body) > settings.IMPORT_MAX_REQUEST_BYTES:
        return JsonResponse({'error': 'request_too_large'}, status=413)
    content_type = request.headers.get('Content-Type', '').split(';', 1)[0].strip().lower()
    if content_type != 'application/json':
        return JsonResponse({'error': 'content_type_must_be_json'}, status=415)
    try:
        verify_gui_request(request)
    except IntegrationAuthenticationError as exc:
        return _auth_error(exc)
    try:
        payload = json.loads(request.body.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return JsonResponse({'error': 'invalid_json'}, status=400)
    try:
        job, created = create_import_job(payload)
    except ValidationError as exc:
        return JsonResponse({'error': 'invalid_import_job', 'details': exc.messages}, status=400)
    return JsonResponse({
        'id': str(job.id),
        'request_key': job.request_key,
        'provider': job.provider_dataset.provider,
        'provider_dataset_id': job.provider_dataset.provider_dataset_id,
        'owner_user_id': job.owner_user_id,
        'status': job.status,
        'created': created,
    }, status=202 if created else 200)


@csrf_exempt
@require_GET
def import_job_detail_view(request, job_id):
    try:
        verify_gui_request(request)
    except IntegrationAuthenticationError as exc:
        return _auth_error(exc)
    job = ImportJob.objects.select_related('provider_dataset').filter(pk=job_id).first()
    if job is None:
        return JsonResponse({'error': 'not_found'}, status=404)
    return JsonResponse({
        'id': str(job.id),
        'request_key': job.request_key,
        'provider': job.provider_dataset.provider,
        'provider_dataset_id': job.provider_dataset.provider_dataset_id,
        'owner_user_id': job.owner_user_id,
        'status': job.status,
        'attempt_count': job.attempt_count,
        'error_code': job.error_code,
        'gui_dataset_id': job.gui_dataset_id,
        'gui_dataset_version_id': job.gui_dataset_version_id,
        'gui_pipeline_run_id': job.gui_pipeline_run_id,
        'files': list(job.files.values(
            'provider_path', 'bucket', 'object_key', 'byte_size', 'sha256', 'status'
        )),
    })
