import json

from django.conf import settings
from django.core.exceptions import ValidationError
from django.http import JsonResponse
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_GET, require_POST

from .authentication import IntegrationAuthenticationError, verify_gui_request
from .models import ImportJob, ModelFileSyncJob, ModelImportJob
from .model_imports import create_model_import_job
from .model_file_sync import (
    ModelFileSyncPrerequisiteError, cancel_model_file_sync_job, create_model_file_sync_job,
    list_model_file_sources, preview_model_files, preview_unimported_model, retry_model_file_sync_job,
)
from .providers import ProviderImportError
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


@csrf_exempt
@require_POST
def create_model_import_job_view(request):
    if len(request.body) > settings.IMPORT_MAX_REQUEST_BYTES:
        return JsonResponse({'error': 'request_too_large'}, status=413)
    if request.headers.get('Content-Type', '').split(';', 1)[0].strip().lower() != 'application/json':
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
        job, created = create_model_import_job(payload)
    except ValidationError as exc:
        return JsonResponse({'error': 'invalid_model_import_job', 'details': exc.messages}, status=400)
    return JsonResponse({
        'id': str(job.id), 'request_key': job.request_key,
        'provider': job.provider, 'provider_model_id': job.provider_model_id,
        'owner_user_id': job.owner_user_id, 'status': job.status, 'created': created,
    }, status=202 if created else 200)


@csrf_exempt
@require_GET
def preview_unimported_model_view(request):
    try:
        verify_gui_request(request)
    except IntegrationAuthenticationError as exc:
        return _auth_error(exc)
    try:
        result = preview_unimported_model(
            request.GET.get('provider', ''), request.GET.get('provider_model_id', ''),
            request.GET.get('source_ref', ''),
        )
    except ValidationError as exc:
        return JsonResponse({'error': 'invalid_model_preview', 'details': exc.messages}, status=400)
    except ProviderImportError as exc:
        return JsonResponse({'error': exc.code}, status=502)
    return JsonResponse(result)


@csrf_exempt
@require_GET
def model_import_job_detail_view(request, job_id):
    try:
        verify_gui_request(request)
    except IntegrationAuthenticationError as exc:
        return _auth_error(exc)
    job = ModelImportJob.objects.filter(pk=job_id).first()
    if job is None:
        return JsonResponse({'error': 'not_found'}, status=404)
    file_job = job.file_sync_jobs.order_by('-created_at').first()
    return JsonResponse({
        'id': str(job.id), 'request_key': job.request_key,
        'provider': job.provider, 'provider_model_id': job.provider_model_id,
        'owner_user_id': job.owner_user_id, 'status': job.status,
        'attempt_count': job.attempt_count, 'error_code': job.error_code,
        'gui_model_id': job.gui_model_id,
        'gui_model_version_id': job.gui_model_version_id,
        'file_sync_job': {
            'id': str(file_job.pk), 'status': file_job.status,
            'error_code': file_job.error_code, 'selected_paths': file_job.selected_paths,
            'source_ref': file_job.source_ref,
        } if file_job else None,
    })


@csrf_exempt
@require_GET
def model_file_sources_view(request, job_id):
    try:
        verify_gui_request(request)
    except IntegrationAuthenticationError as exc:
        return _auth_error(exc)
    job = ModelImportJob.objects.filter(pk=job_id).first()
    if job is None:
        return JsonResponse({'error': 'not_found'}, status=404)
    try:
        sources = list_model_file_sources(job)
    except ModelFileSyncPrerequisiteError as exc:
        return JsonResponse({'error': exc.code}, status=409)
    except ValidationError as exc:
        return JsonResponse({'error': 'invalid_import_job', 'details': exc.messages}, status=400)
    except ProviderImportError as exc:
        return JsonResponse({'error': exc.code}, status=502)
    return JsonResponse({'sources': sources})


@csrf_exempt
@require_GET
def preview_model_files_view(request, job_id):
    try:
        verify_gui_request(request)
    except IntegrationAuthenticationError as exc:
        return _auth_error(exc)
    job = ModelImportJob.objects.filter(pk=job_id).first()
    if job is None:
        return JsonResponse({'error': 'not_found'}, status=404)
    try:
        preview = preview_model_files(job, request.GET.get('source_ref') or job.revision)
    except ModelFileSyncPrerequisiteError as exc:
        return JsonResponse({'error': exc.code}, status=409)
    except ValidationError as exc:
        return JsonResponse({'error': 'invalid_source_ref', 'details': exc.messages}, status=400)
    except ProviderImportError as exc:
        return JsonResponse({'error': exc.code}, status=502)
    return JsonResponse(preview)


@csrf_exempt
@require_POST
def create_model_file_sync_job_view(request):
    if len(request.body) > settings.IMPORT_MAX_REQUEST_BYTES:
        return JsonResponse({'error': 'request_too_large'}, status=413)
    if request.headers.get('Content-Type', '').split(';', 1)[0].strip().lower() != 'application/json':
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
        job, created = create_model_file_sync_job(payload)
    except ModelFileSyncPrerequisiteError as exc:
        return JsonResponse({'error': exc.code}, status=409)
    except ValidationError as exc:
        return JsonResponse({'error': 'invalid_model_file_sync_job', 'details': exc.messages}, status=400)
    return JsonResponse({'id': str(job.pk), 'status': job.status, 'created': created}, status=202 if created else 200)


@csrf_exempt
@require_GET
def model_file_sync_job_detail_view(request, job_id):
    try:
        verify_gui_request(request)
    except IntegrationAuthenticationError as exc:
        return _auth_error(exc)
    job = ModelFileSyncJob.objects.filter(pk=job_id).first()
    if job is None:
        return JsonResponse({'error': 'not_found'}, status=404)
    return JsonResponse({
        'id': str(job.pk), 'import_job_id': str(job.import_job_id),
        'status': job.status, 'attempt_count': job.attempt_count,
        'error_code': job.error_code, 'error_message': job.error_message,
        'total_files': len(job.selected_paths), 'completed_files': len(job.manifest),
        'completed_bytes': sum(item.get('byte_size', 0) for item in job.manifest),
        'total_bytes': job.total_bytes, 'current_file': job.current_file if job.status == ImportJob.Status.RUNNING else '',
        'phase': 'handoff' if job.status == ImportJob.Status.RUNNING and job.handoff_started_at else 'transfer',
        'completed_paths': [item.get('path', '') for item in job.manifest],
        'can_retry': job.status in (ImportJob.Status.FAILED, ImportJob.Status.CANCELLED),
        'can_cancel': job.status in (ImportJob.Status.QUEUED, ImportJob.Status.RUNNING) and not job.handoff_started_at,
        'files': job.manifest if job.status == ImportJob.Status.SUCCEEDED else [],
    })


@csrf_exempt
@require_POST
def retry_model_file_sync_job_view(request, job_id):
    try:
        verify_gui_request(request)
    except IntegrationAuthenticationError as exc:
        return _auth_error(exc)
    try:
        job, changed, previous_status = retry_model_file_sync_job(job_id)
    except ModelFileSyncJob.DoesNotExist:
        return JsonResponse({'error': 'not_found'}, status=404)
    except ProviderImportError as exc:
        return JsonResponse({'error': exc.code}, status=409)
    return JsonResponse({'id': str(job.pk), 'status': job.status, 'changed': changed, 'previous_status': previous_status})


@csrf_exempt
@require_POST
def cancel_model_file_sync_job_view(request, job_id):
    try:
        verify_gui_request(request)
    except IntegrationAuthenticationError as exc:
        return _auth_error(exc)
    try:
        job, changed, previous_status = cancel_model_file_sync_job(job_id)
    except ModelFileSyncJob.DoesNotExist:
        return JsonResponse({'error': 'not_found'}, status=404)
    except ProviderImportError as exc:
        return JsonResponse({'error': exc.code}, status=409)
    return JsonResponse({'id': str(job.pk), 'status': job.status, 'changed': changed, 'previous_status': previous_status})
