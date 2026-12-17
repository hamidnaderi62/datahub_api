import hashlib
import hmac
import io
import json
import os
import tarfile
import tempfile
import time
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from django.core.exceptions import ValidationError
from django.test import Client, TestCase, override_settings
from django.utils import timezone

from .model_file_sync import (
    _ensure_temp_space, _kaggle_members, _stream_hf_to_s3,
    cancel_model_file_sync_job, create_model_file_sync_job,
    list_model_file_sources, preview_model_files, process_model_file_sync_job, recover_stale_model_file_sync_jobs,
    preview_unimported_model,
    retry_model_file_sync_job,
)
from .models import ImportJob, ModelFileSyncJob, ModelImportJob
from .model_storage_cleanup import cleanup_model_staging
from .providers import ProviderImportError


class ModelFileSyncTests(TestCase):
    def setUp(self):
        self.import_job = ModelImportJob.objects.create(
            request_key='metadata-001', provider='huggingface',
            provider_model_id='owner/example', owner_user_id=42,
            status=ImportJob.Status.SUCCEEDED, revision='a' * 40,
            metadata={'title': 'Example', 'license': 'apache-2.0'},
            gui_model_id=7, gui_model_version_id=9,
        )
        self.payload = {
            'request_key': 'files-001', 'import_job_id': str(self.import_job.pk),
            'source_ref': 'a' * 40, 'selected_paths': ['weights.safetensors'],
        }

    def test_create_requires_explicit_safe_file_selection(self):
        first, created = create_model_file_sync_job(self.payload)
        replay, retried = create_model_file_sync_job(self.payload)
        self.assertTrue(created)
        self.assertFalse(retried)
        self.assertEqual(first.pk, replay.pk)
        self.assertFalse(first.redistribution_confirmed)
        with self.assertRaises(ValidationError):
            create_model_file_sync_job({**self.payload, 'request_key': 'files-002', 'selected_paths': ['../secret']})
        with self.assertRaises(ValidationError):
            create_model_file_sync_job({**self.payload, 'request_key': 'files-003', 'selected_paths': []})
        with self.assertRaises(ValidationError):
            create_model_file_sync_job({**self.payload, 'source_ref': 'b' * 40})

    @patch('ingestion.model_file_sync.preview_model_files')
    @patch('ingestion.model_file_sync.list_model_file_sources')
    @patch('ingestion.model_imports.discover_kaggle_model')
    def test_kaggle_preview_defaults_to_first_available_variation(self, discover, sources, files):
        discover.return_value = SimpleNamespace(revision='metadata', metadata={'title': 'Example'})
        sources.return_value = [
            {'source_ref': 'owner/example/onnx/main/1', 'label': 'ONNX'},
            {'source_ref': 'owner/example/pytorch/main/2', 'label': 'PyTorch'},
        ]
        files.return_value = {'source_ref': sources.return_value[0]['source_ref'], 'files': []}
        preview = preview_unimported_model('kaggle', 'owner/example')
        self.assertEqual(preview['preview']['source_ref'], sources.return_value[0]['source_ref'])
        files.assert_called_once()

    @override_settings(GUI_IMPORT_HMAC_SECRET='test-shared-secret')
    @patch('ingestion.model_file_sync.HfApi')
    def test_missing_license_allows_file_preview_and_transfer_without_acknowledgement(self, api_factory):
        self.import_job.metadata = {'title': 'Unlicensed model'}
        self.import_job.save(update_fields=['metadata'])
        api_factory.return_value.model_info.return_value = SimpleNamespace(
            gated=False, private=False,
            siblings=[SimpleNamespace(rfilename='weights.safetensors', size=4, lfs=None)],
        )
        self.assertEqual(list_model_file_sources(self.import_job)[0]['source_ref'], 'a' * 40)
        timestamp = str(int(time.time()))
        signature = hmac.new(b'test-shared-secret', timestamp.encode() + b'.', hashlib.sha256).hexdigest()
        headers = {'HTTP_X_DATAHUB_TIMESTAMP': timestamp, 'HTTP_X_DATAHUB_SIGNATURE': signature}
        response = Client().get(f'/api/v1/model-import-jobs/{self.import_job.pk}/file-sources/', **headers)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['sources'][0]['source_ref'], 'a' * 40)
        response = Client().get(f'/api/v1/model-import-jobs/{self.import_job.pk}/files/', **headers)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['files'][0]['path'], 'weights.safetensors')
        self.assertEqual(response.json()['max_selected_files'], 50)
        body = json.dumps(self.payload).encode()
        post_signature = hmac.new(b'test-shared-secret', timestamp.encode() + b'.' + body, hashlib.sha256).hexdigest()
        response = Client().post(
            '/api/v1/model-file-sync-jobs/', body, content_type='application/json',
            HTTP_X_DATAHUB_TIMESTAMP=timestamp, HTTP_X_DATAHUB_SIGNATURE=post_signature,
        )
        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.json()['status'], 'queued')
        self.assertFalse(ModelFileSyncJob.objects.get(pk=response.json()['id']).redistribution_confirmed)

    @patch('ingestion.model_file_sync.HfApi')
    def test_huggingface_preview_is_pinned_and_rejects_gated(self, api_factory):
        source_sha = hashlib.sha256(b'data').hexdigest()
        api_factory.return_value.model_info.return_value = SimpleNamespace(
            gated=False, private=False,
            siblings=[SimpleNamespace(rfilename='weights.safetensors', size=4,
                                      lfs=SimpleNamespace(sha256=source_sha))],
        )
        preview = preview_model_files(self.import_job, 'a' * 40)
        self.assertEqual(preview['files'][0]['path'], 'weights.safetensors')
        self.assertEqual(preview['files'][0]['source_sha256'], source_sha)
        api_factory.return_value.model_info.assert_called_once_with(
            'owner/example', revision='a' * 40, files_metadata=True,
        )
        api_factory.return_value.model_info.return_value.gated = True
        with self.assertRaises(ProviderImportError) as raised:
            preview_model_files(self.import_job, 'a' * 40)
        self.assertEqual(raised.exception.code, 'MODEL_RESTRICTED')

    @patch('ingestion.model_file_sync.KaggleProvider._api')
    def test_kaggle_preview_requires_exact_variation_version(self, api_factory):
        self.import_job.provider = 'kaggle'
        self.import_job.save(update_fields=['provider'])
        api_factory.return_value.model_instance_version_files.return_value = SimpleNamespace(
            files=[SimpleNamespace(name='model.safetensors', total_bytes=4)],
            next_page_token=None,
        )
        preview = preview_model_files(self.import_job, 'owner/example/pytorch/main/1')
        self.assertEqual(preview['total_bytes'], 4)
        with self.assertRaises(ValidationError):
            preview_model_files(self.import_job, 'other/example/pytorch/main/1')

    @patch('ingestion.model_file_sync.KaggleProvider._api')
    def test_kaggle_sources_are_real_pinned_variations(self, api_factory):
        self.import_job.provider = 'kaggle'
        self.import_job.save(update_fields=['provider'])
        api_factory.return_value.model_get.return_value = SimpleNamespace(
            is_private=False,
            instances=[
                SimpleNamespace(url='https://www.kaggle.com/models/owner/example/PyTorch/main', version_number=2),
                SimpleNamespace(url='https://www.kaggle.com/models/owner/example/ONNX/compact', version_number=1),
                SimpleNamespace(url='https://www.kaggle.com/models/other/example/PyTorch/main', version_number=3),
                SimpleNamespace(url='https://evil.example/models/owner/example/PyTorch/main', version_number=4),
            ],
        )
        self.assertEqual(list_model_file_sources(self.import_job), [
            {'source_ref': 'owner/example/ONNX/compact/1', 'label': 'ONNX · compact · v1'},
            {'source_ref': 'owner/example/PyTorch/main/2', 'label': 'PyTorch · main · v2'},
        ])

    @patch('ingestion.views.list_model_file_sources')
    @override_settings(GUI_IMPORT_HMAC_SECRET='test-shared-secret')
    def test_model_source_endpoint_requires_signed_request(self, list_sources):
        list_sources.return_value = [{'source_ref': 'a' * 40, 'label': 'Imported commit'}]
        url = f'/api/v1/model-import-jobs/{self.import_job.pk}/file-sources/'
        self.assertEqual(Client().get(url).status_code, 401)
        timestamp = str(int(time.time()))
        signature = hmac.new(b'test-shared-secret', timestamp.encode() + b'.', hashlib.sha256).hexdigest()
        response = Client().get(url, HTTP_X_DATAHUB_TIMESTAMP=timestamp, HTTP_X_DATAHUB_SIGNATURE=signature)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['sources'], list_sources.return_value)

    @staticmethod
    def _response(chunks):
        response = MagicMock()
        response.__enter__.return_value = response
        response.iter_content.return_value = iter(chunks)
        return response

    @patch('ingestion.model_file_sync.requests.get')
    @override_settings(IMPORT_MAX_BYTES=100, HF_TOKEN='')
    def test_hf_lfs_streams_to_s3_without_temp_file(self, get):
        data = b'large-model-bytes'
        digest = hashlib.sha256(data).hexdigest()
        get.return_value = self._response([data[:5], data[5:10], data[10:]])
        client = MagicMock()
        client.head_object.return_value = {'ContentLength': len(data), 'Metadata': {'sha256': digest}}
        with patch('ingestion.model_file_sync.S3_PART_BYTES', 5):
            client.create_multipart_upload.return_value = {'UploadId': 'upload-1'}
            client.upload_part.side_effect = [{'ETag': 'part-1'}, {'ETag': 'part-2'}, {'ETag': 'part-3'}]
            result = _stream_hf_to_s3(
                client, 'owner/example', 'weights.safetensors', 'a' * 40,
                {'byte_size': len(data), 'source_sha256': digest}, 'bucket', 'model-imports/test/', lambda: None,
            )
        self.assertEqual(result[:2], (digest, len(data)))
        self.assertEqual(client.upload_part.call_count, 3)
        self.assertEqual(client.create_multipart_upload.call_args.kwargs['Metadata'], {'sha256': digest})
        client.complete_multipart_upload.assert_called_once()
        client.abort_multipart_upload.assert_not_called()
        self.assertIn('/resolve/' + 'a' * 40 + '/', get.call_args.args[0])
        self.assertTrue(get.call_args.kwargs['stream'])

    @patch('ingestion.model_file_sync.requests.get')
    @override_settings(IMPORT_MAX_BYTES=100, HF_TOKEN='')
    def test_hf_git_file_uses_two_diskless_passes(self, get):
        data = b'config-data'
        digest = hashlib.sha256(data).hexdigest()
        get.side_effect = [self._response([data]), self._response([data])]
        client = MagicMock()
        client.head_object.return_value = {'ContentLength': len(data), 'Metadata': {'sha256': digest}}
        result = _stream_hf_to_s3(
            client, 'owner/example', 'config.json', 'a' * 40,
            {'byte_size': len(data)}, 'bucket', 'model-imports/test/', lambda: None,
        )
        self.assertEqual(result[:2], (digest, len(data)))
        self.assertEqual(get.call_count, 2)
        self.assertEqual(client.put_object.call_args.kwargs['Body'], data)

    @patch('ingestion.model_file_sync.requests.get')
    @override_settings(IMPORT_MAX_BYTES=100, HF_TOKEN='')
    def test_hf_checksum_mismatch_aborts_before_s3_completion(self, get):
        data = b'wrong-model-data'
        get.return_value = self._response([data])
        client = MagicMock()
        client.create_multipart_upload.return_value = {'UploadId': 'upload-1'}
        client.upload_part.return_value = {'ETag': 'part-1'}
        with patch('ingestion.model_file_sync.S3_PART_BYTES', 5):
            with self.assertRaises(ProviderImportError) as raised:
                _stream_hf_to_s3(
                    client, 'owner/example', 'weights.safetensors', 'a' * 40,
                    {'byte_size': len(data), 'source_sha256': hashlib.sha256(b'other').hexdigest()},
                    'bucket', 'model-imports/test/', lambda: None,
                )
        self.assertEqual(raised.exception.code, 'PROVIDER_CHECKSUM_MISMATCH')
        client.complete_multipart_upload.assert_not_called()
        client.abort_multipart_upload.assert_called_once()

    @patch('ingestion.model_file_sync.requests.get')
    @override_settings(IMPORT_MAX_BYTES=100, HF_TOKEN='')
    def test_hf_oversized_stream_aborts_multipart(self, get):
        get.return_value = self._response([b'123456', b'789012'])
        client = MagicMock()
        client.create_multipart_upload.return_value = {'UploadId': 'upload-1'}
        client.upload_part.return_value = {'ETag': 'part-1'}
        with patch('ingestion.model_file_sync.S3_PART_BYTES', 5):
            with self.assertRaises(ProviderImportError) as raised:
                _stream_hf_to_s3(
                    client, 'owner/example', 'weights.safetensors', 'a' * 40,
                    {'byte_size': 10, 'source_sha256': hashlib.sha256(b'1234567890').hexdigest()},
                    'bucket', 'model-imports/test/', lambda: None,
                )
        self.assertEqual(raised.exception.code, 'PROVIDER_FILE_SIZE_CHANGED')
        client.complete_multipart_upload.assert_not_called()
        client.abort_multipart_upload.assert_called_once()

    @patch('ingestion.model_file_sync.requests.get')
    @override_settings(IMPORT_MAX_BYTES=100, HF_TOKEN='')
    def test_hf_s3_part_failure_aborts_multipart(self, get):
        data = b'1234567890'
        get.return_value = self._response([data[:5], data[5:]])
        client = MagicMock()
        client.create_multipart_upload.return_value = {'UploadId': 'upload-1'}
        client.upload_part.side_effect = RuntimeError('S3 temporarily unavailable')
        with patch('ingestion.model_file_sync.S3_PART_BYTES', 5):
            with self.assertRaises(ProviderImportError) as raised:
                _stream_hf_to_s3(
                    client, 'owner/example', 'weights.safetensors', 'a' * 40,
                    {'byte_size': len(data), 'source_sha256': hashlib.sha256(data).hexdigest()},
                    'bucket', 'model-imports/test/', lambda: None,
                )
        self.assertEqual(raised.exception.code, 'S3_UPLOAD_FAILED')
        client.complete_multipart_upload.assert_not_called()
        client.abort_multipart_upload.assert_called_once()

    @patch('ingestion.model_file_sync.requests.get')
    @override_settings(IMPORT_MAX_BYTES=100, HF_TOKEN='')
    def test_hf_cancellation_aborts_multipart(self, get):
        data = b'1234567890'
        get.return_value = self._response([data[:5], data[5:]])
        client = MagicMock()
        client.create_multipart_upload.return_value = {'UploadId': 'upload-1'}
        client.upload_part.return_value = {'ETag': 'part-1'}
        checks = iter([None, None, None, ProviderImportError('WORKER_LEASE_LOST')])

        def assert_active():
            outcome = next(checks)
            if outcome:
                raise outcome

        with patch('ingestion.model_file_sync.S3_PART_BYTES', 5):
            with self.assertRaises(ProviderImportError) as raised:
                _stream_hf_to_s3(
                    client, 'owner/example', 'weights.safetensors', 'a' * 40,
                    {'byte_size': len(data), 'source_sha256': hashlib.sha256(data).hexdigest()},
                    'bucket', 'model-imports/test/', assert_active,
                )
        self.assertEqual(raised.exception.code, 'WORKER_LEASE_LOST')
        client.complete_multipart_upload.assert_not_called()
        client.abort_multipart_upload.assert_called_once()

    @patch('ingestion.model_file_sync._send_gui')
    @patch('ingestion.model_file_sync._storage_client')
    @patch('ingestion.model_file_sync._hf_chunks')
    @patch('ingestion.model_file_sync.preview_model_files')
    @override_settings(IMPORT_QUARANTINE_BUCKET='model-quarantine')
    def test_worker_uploads_and_hands_off_manifest(self, preview, download, client_factory, handoff):
        preview.return_value = {
            'files': [{'path': 'weights.safetensors', 'byte_size': 4, 'role': 'weights',
                       'source_sha256': hashlib.sha256(b'data').hexdigest()}],
            'total_bytes': 4,
        }
        download.return_value = iter([b'data'])
        client_factory.return_value.head_object.return_value = {
            'ContentLength': 4, 'Metadata': {'sha256': hashlib.sha256(b'data').hexdigest()},
        }
        sync, _ = create_model_file_sync_job(self.payload)
        process_model_file_sync_job(sync.pk)
        sync.refresh_from_db()
        self.import_job.refresh_from_db()
        self.assertEqual(sync.status, ImportJob.Status.SUCCEEDED)
        self.assertEqual(self.import_job.status, ImportJob.Status.SUCCEEDED)
        self.assertEqual(sync.manifest[0]['sha256'], hashlib.sha256(b'data').hexdigest())
        self.assertTrue(sync.manifest[0]['object_key'].startswith('model-imports/huggingface/'))
        self.assertIn(hashlib.sha256(b'data').hexdigest()[:12], sync.manifest[0]['object_key'])
        handoff.assert_called_once()
        self.assertEqual(handoff.call_args.kwargs['request_key'], 'files-001')

    @patch('ingestion.model_file_sync._send_gui')
    @patch('ingestion.model_file_sync._storage_client')
    @patch('ingestion.model_file_sync._hf_chunks')
    @patch('ingestion.model_file_sync.preview_model_files')
    @override_settings(IMPORT_QUARANTINE_BUCKET='model-quarantine')
    def test_expired_worker_resumes_without_reuploading_verified_file(self, preview, download, client_factory, handoff):
        preview.return_value = {'files': [
            {'path': 'first.safetensors', 'byte_size': 4, 'role': 'weights',
             'source_sha256': hashlib.sha256(b'data').hexdigest()},
            {'path': 'second.safetensors', 'byte_size': 4, 'role': 'weights',
             'source_sha256': hashlib.sha256(b'data').hexdigest()},
        ]}
        self.payload['selected_paths'] = ['first.safetensors', 'second.safetensors']
        client_factory.return_value.head_object.return_value = {
            'ContentLength': 4, 'Metadata': {'sha256': hashlib.sha256(b'data').hexdigest()},
        }
        download.side_effect = [iter([b'data']), KeyboardInterrupt(), iter([b'data'])]
        sync, _ = create_model_file_sync_job(self.payload)
        with self.assertRaises(KeyboardInterrupt):
            process_model_file_sync_job(sync.pk)
        sync.refresh_from_db()
        self.assertEqual(sync.status, ImportJob.Status.RUNNING)
        self.assertEqual([item['path'] for item in sync.manifest], ['first.safetensors'])
        ModelFileSyncJob.objects.filter(pk=sync.pk).update(lease_expires_at=timezone.now() - timedelta(seconds=1))
        self.assertEqual(recover_stale_model_file_sync_jobs(), 1)
        process_model_file_sync_job(sync.pk)
        sync.refresh_from_db()
        self.assertEqual(sync.status, ImportJob.Status.SUCCEEDED)
        self.assertEqual(sync.attempt_count, 2)
        self.assertEqual(len(sync.manifest), 2)
        self.assertEqual(client_factory.return_value.put_object.call_count, 2)
        self.assertEqual(download.call_count, 3)
        handoff.assert_called_once()

    @patch('ingestion.model_file_sync._send_gui')
    @patch('ingestion.model_file_sync._storage_client')
    @patch('ingestion.model_file_sync._hf_chunks')
    @patch('ingestion.model_file_sync.preview_model_files')
    @override_settings(IMPORT_QUARANTINE_BUCKET='model-quarantine')
    def test_handoff_failure_keeps_completed_manifest(self, preview, download, client_factory, handoff):
        preview.return_value = {'files': [{'path': 'weights.safetensors', 'byte_size': 4, 'role': 'weights',
                                           'source_sha256': hashlib.sha256(b'data').hexdigest()}]}
        client_factory.return_value.head_object.return_value = {
            'ContentLength': 4, 'Metadata': {'sha256': hashlib.sha256(b'data').hexdigest()},
        }
        handoff.side_effect = RuntimeError('GUI temporarily unavailable')
        download.return_value = iter([b'data'])
        sync, _ = create_model_file_sync_job(self.payload)
        with self.assertRaises(ProviderImportError):
            process_model_file_sync_job(sync.pk)
        sync.refresh_from_db()
        self.assertEqual(sync.status, ImportJob.Status.FAILED)
        self.assertEqual(len(sync.manifest), 1)
        self.assertEqual(sync.manifest[0]['sha256'], hashlib.sha256(b'data').hexdigest())
        handoff.side_effect = None
        process_model_file_sync_job(retry_model_file_sync_job(sync.pk)[0].pk)
        sync.refresh_from_db()
        self.assertEqual(sync.status, ImportJob.Status.SUCCEEDED)
        self.assertEqual(download.call_count, 1)
        self.assertEqual(client_factory.return_value.put_object.call_count, 1)

    @patch('ingestion.model_file_sync._send_gui')
    @patch('ingestion.model_file_sync._storage_client')
    @patch('ingestion.model_file_sync._hf_chunks')
    @patch('ingestion.model_file_sync.preview_model_files')
    @override_settings(IMPORT_QUARANTINE_BUCKET='model-quarantine')
    def test_cancel_running_job_fences_worker_before_handoff(self, preview, download, client_factory, handoff):
        preview.return_value = {'files': [{'path': 'weights.safetensors', 'byte_size': 4, 'role': 'weights',
                                           'source_sha256': hashlib.sha256(b'data').hexdigest()}]}
        client_factory.return_value.head_object.return_value = {
            'ContentLength': 4, 'Metadata': {'sha256': hashlib.sha256(b'data').hexdigest()},
        }
        download.return_value = iter([b'data'])
        sync, _ = create_model_file_sync_job(self.payload)
        client_factory.return_value.put_object.side_effect = lambda *args, **kwargs: cancel_model_file_sync_job(sync.pk)
        result = process_model_file_sync_job(sync.pk)
        self.assertEqual(result.status, ImportJob.Status.CANCELLED)
        sync.refresh_from_db()
        self.assertEqual(sync.status, ImportJob.Status.CANCELLED)
        handoff.assert_not_called()

    def test_cancel_is_idempotent_but_handoff_cannot_be_cancelled(self):
        sync, _ = create_model_file_sync_job(self.payload)
        self.assertTrue(cancel_model_file_sync_job(sync.pk)[1])
        self.assertFalse(cancel_model_file_sync_job(sync.pk)[1])
        self.assertTrue(retry_model_file_sync_job(sync.pk)[1])
        ModelFileSyncJob.objects.filter(pk=sync.pk).update(
            status=ImportJob.Status.RUNNING, handoff_started_at=timezone.now(),
        )
        with self.assertRaises(ProviderImportError) as raised:
            cancel_model_file_sync_job(sync.pk)
        self.assertEqual(raised.exception.code, 'MODEL_FILE_CANCEL_NOT_ALLOWED')

    @override_settings(GUI_IMPORT_HMAC_SECRET='test-shared-secret')
    def test_signed_retry_cancel_and_progress_endpoints(self):
        sync, _ = create_model_file_sync_job(self.payload)
        base = f'/api/v1/model-file-sync-jobs/{sync.pk}/'
        client = Client()
        self.assertEqual(client.post(base + 'cancel/').status_code, 401)
        timestamp = str(int(time.time()))
        signature = hmac.new(b'test-shared-secret', timestamp.encode() + b'.', hashlib.sha256).hexdigest()
        headers = {'HTTP_X_DATAHUB_TIMESTAMP': timestamp, 'HTTP_X_DATAHUB_SIGNATURE': signature}
        self.assertEqual(client.generic('POST', base + 'cancel/', b'', **headers).json()['status'], 'cancelled')
        self.assertEqual(client.get(base, **headers).json()['total_files'], 1)
        self.assertEqual(client.generic('POST', base + 'retry/', b'', **headers).json()['status'], 'queued')
        self.assertEqual(client.generic('POST', base + 'retry/', b'', **headers).json()['changed'], False)

    def test_recovery_stops_after_three_expired_attempts(self):
        sync, _ = create_model_file_sync_job(self.payload)
        ModelFileSyncJob.objects.filter(pk=sync.pk).update(
            status=ImportJob.Status.RUNNING, attempt_count=3,
            lease_expires_at=timezone.now() - timedelta(seconds=1),
        )
        self.assertEqual(recover_stale_model_file_sync_jobs(), 1)
        sync.refresh_from_db()
        self.assertEqual(sync.status, ImportJob.Status.FAILED)
        self.assertEqual(sync.error_code, 'WORKER_LEASE_EXPIRED')

    @patch('ingestion.model_file_sync._storage_client')
    @patch('ingestion.model_file_sync._hf_chunks')
    @patch('ingestion.model_file_sync.preview_model_files')
    @override_settings(IMPORT_QUARANTINE_BUCKET='model-quarantine')
    def test_transfer_failure_keeps_metadata_import(self, preview, download, client_factory):
        preview.return_value = {'files': [{'path': 'weights.safetensors', 'byte_size': 4, 'role': 'weights'}]}
        download.side_effect = ProviderImportError('PROVIDER_DOWNLOAD_FAILED')
        sync, _ = create_model_file_sync_job(self.payload)
        with self.assertRaises(ProviderImportError):
            process_model_file_sync_job(sync.pk)
        sync.refresh_from_db()
        self.import_job.refresh_from_db()
        self.assertEqual(sync.status, ImportJob.Status.FAILED)
        self.assertEqual(sync.error_code, 'PROVIDER_DOWNLOAD_FAILED')
        self.assertEqual(self.import_job.status, ImportJob.Status.SUCCEEDED)

    def test_kaggle_archive_rejects_unsafe_member(self):
        with tempfile.TemporaryDirectory() as directory:
            archive_path = os.path.join(directory, 'model.tar.gz')
            with tarfile.open(archive_path, 'w:gz') as archive:
                member = tarfile.TarInfo('../weights.safetensors')
                member.size = 4
                archive.addfile(member, io.BytesIO(b'data'))
            with self.assertRaises(ProviderImportError):
                _kaggle_members(archive_path, ['weights.safetensors'], directory)

    @patch('ingestion.model_file_sync.shutil.disk_usage')
    @override_settings(MODEL_SYNC_MIN_FREE_BYTES=100)
    def test_transfer_requires_temporary_space(self, disk_usage):
        disk_usage.return_value = SimpleNamespace(free=107)
        with self.assertRaises(ProviderImportError) as raised:
            _ensure_temp_space('/tmp', 4)
        self.assertEqual(raised.exception.code, 'MODEL_TEMP_SPACE_INSUFFICIENT')
        disk_usage.return_value = SimpleNamespace(free=108)
        _ensure_temp_space('/tmp', 4)

    def test_kaggle_archive_size_must_match_preview(self):
        with tempfile.TemporaryDirectory() as directory:
            archive_path = os.path.join(directory, 'model.tar.gz')
            with tarfile.open(archive_path, 'w:gz') as archive:
                member = tarfile.TarInfo('weights.safetensors')
                member.size = 4
                archive.addfile(member, io.BytesIO(b'data'))
            with self.assertRaises(ProviderImportError) as raised:
                _kaggle_members(archive_path, ['weights.safetensors'], directory,
                                {'weights.safetensors': 5})
            self.assertEqual(raised.exception.code, 'PROVIDER_FILE_SIZE_CHANGED')

    @patch('ingestion.model_storage_cleanup._gui_referenced_keys')
    @patch('ingestion.model_storage_cleanup._storage_client')
    @override_settings(IMPORT_QUARANTINE_BUCKET='model-quarantine')
    def test_cleanup_is_dry_run_and_protects_checkpoints_and_gui_references(self, client_factory, gui_keys):
        sync, _ = create_model_file_sync_job(self.payload)
        prefix = 'model-imports/huggingface/' + hashlib.sha256(sync.request_key.encode()).hexdigest() + '/'
        checkpoint = prefix + 'checkpoint'
        attached = prefix + 'attached'
        orphan = prefix + 'orphan'
        recent = prefix + 'recent'
        old = timezone.now() - timedelta(days=9)
        ModelFileSyncJob.objects.filter(pk=sync.pk).update(
            status=ImportJob.Status.FAILED, finished_at=old,
            manifest=[{'bucket': 'model-quarantine', 'object_key': checkpoint}],
        )
        gui_keys.return_value = {attached}
        client = client_factory.return_value
        client.get_paginator.return_value.paginate.return_value = [{
            'Contents': [
                {'Key': checkpoint, 'LastModified': old},
                {'Key': attached, 'LastModified': old},
                {'Key': orphan, 'LastModified': old},
                {'Key': recent, 'LastModified': timezone.now()},
            ],
        }]
        report = cleanup_model_staging(older_than_days=7)
        self.assertEqual(report['orphan_objects'], 1)
        self.assertEqual(report['deleted_objects'], 0)
        client.delete_object.assert_not_called()
        report = cleanup_model_staging(older_than_days=7, execute=True)
        self.assertEqual(report['deleted_objects'], 1)
        client.delete_object.assert_called_once_with(Bucket='model-quarantine', Key=orphan)

    @patch('ingestion.model_storage_cleanup._gui_referenced_keys', side_effect=RuntimeError('GUI table unavailable'))
    @patch('ingestion.model_storage_cleanup._storage_client')
    @override_settings(IMPORT_QUARANTINE_BUCKET='model-quarantine')
    def test_cleanup_fails_closed_without_gui_references(self, client_factory, gui_keys):
        sync, _ = create_model_file_sync_job(self.payload)
        ModelFileSyncJob.objects.filter(pk=sync.pk).update(
            status=ImportJob.Status.CANCELLED, finished_at=timezone.now() - timedelta(days=9),
        )
        with self.assertRaises(RuntimeError):
            cleanup_model_staging(execute=True)
        client_factory.return_value.delete_object.assert_not_called()

    @patch('ingestion.model_storage_cleanup._gui_referenced_keys', return_value=set())
    @patch('ingestion.model_storage_cleanup._storage_client')
    @override_settings(IMPORT_QUARANTINE_BUCKET='model-quarantine')
    def test_cleanup_aborts_only_old_multipart_uploads_for_terminal_jobs(self, client_factory, gui_keys):
        sync, _ = create_model_file_sync_job(self.payload)
        prefix = 'model-imports/huggingface/' + hashlib.sha256(sync.request_key.encode()).hexdigest() + '/'
        old = timezone.now() - timedelta(days=9)
        ModelFileSyncJob.objects.filter(pk=sync.pk).update(
            status=ImportJob.Status.SUCCEEDED, finished_at=old,
        )
        client = client_factory.return_value
        objects = client.get_paginator.return_value
        objects.paginate.side_effect = [
            [{'Contents': []}],
            [{'Uploads': [
                {'Key': prefix + 'old', 'UploadId': 'one', 'Initiated': old},
                {'Key': prefix + 'new', 'UploadId': 'two', 'Initiated': timezone.now()},
            ]}],
        ]
        report = cleanup_model_staging(include_multipart=True, execute=True)
        self.assertEqual(report['aborted_uploads'], 1)
        client.abort_multipart_upload.assert_called_once_with(
            Bucket='model-quarantine', Key=prefix + 'old', UploadId='one',
        )

    @patch('ingestion.model_storage_cleanup._gui_referenced_keys')
    @patch('ingestion.model_storage_cleanup._storage_client')
    @override_settings(IMPORT_QUARANTINE_BUCKET='model-quarantine')
    def test_cleanup_does_not_scan_active_job(self, client_factory, gui_keys):
        sync, _ = create_model_file_sync_job(self.payload)
        ModelFileSyncJob.objects.filter(pk=sync.pk).update(
            status=ImportJob.Status.RUNNING, finished_at=timezone.now() - timedelta(days=9),
        )
        report = cleanup_model_staging(execute=True)
        self.assertEqual(report['scanned_jobs'], 0)
        client_factory.return_value.get_paginator.assert_not_called()
        gui_keys.assert_not_called()
