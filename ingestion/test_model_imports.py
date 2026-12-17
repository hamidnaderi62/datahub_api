import hashlib
import hmac
import json
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

from django.core.exceptions import ValidationError
from django.test import Client, TestCase, override_settings

from .model_imports import (
    ModelSnapshot, create_model_import_job, discover_huggingface_model,
    discover_kaggle_model, process_model_import_job,
)
from .models import ModelFileSyncJob, ModelImportJob
from .providers import ProviderImportError


class ModelImportTests(TestCase):
    payload = {
        'request_key': 'gui-model-001', 'provider': 'huggingface',
        'provider_model_id': 'owner/example-model', 'owner_user_id': 42,
    }

    def test_job_creation_is_idempotent_and_typed(self):
        first, created = create_model_import_job(self.payload)
        second, retried = create_model_import_job(self.payload)
        self.assertTrue(created)
        self.assertFalse(retried)
        self.assertEqual(first.pk, second.pk)
        self.assertEqual(ModelImportJob.objects.count(), 1)
        with self.assertRaises(ValidationError):
            create_model_import_job({**self.payload, 'provider_model_id': 'other/model'})

    @patch('ingestion.model_file_sync.preview_unimported_model')
    def test_selected_file_import_is_pinned_and_idempotent(self, preview):
        preview.return_value = {'preview': {
            'source_ref': 'a' * 40, 'files': [{'path': 'weights.safetensors'}], 'max_selected_files': 50,
        }}
        payload = {**self.payload, 'source_ref': 'a' * 40, 'selected_paths': ['weights.safetensors']}
        first, created = create_model_import_job(payload)
        second, created_again = create_model_import_job(payload)
        self.assertTrue(created)
        self.assertFalse(created_again)
        self.assertEqual(first.pk, second.pk)
        self.assertEqual(first.selected_paths, ['weights.safetensors'])
        with self.assertRaises(ValidationError):
            create_model_import_job({**payload, 'selected_paths': ['other.bin']})

    @patch('ingestion.model_imports._send_gui')
    @patch('ingestion.model_imports.discover_huggingface_model')
    @patch('ingestion.model_file_sync.preview_unimported_model')
    def test_selected_files_are_queued_after_metadata_handoff(self, preview, discover, handoff):
        preview.return_value = {'preview': {
            'source_ref': 'a' * 40, 'files': [{'path': 'weights.safetensors'}], 'max_selected_files': 50,
        }}
        job, _ = create_model_import_job({**self.payload, 'source_ref': 'a' * 40, 'selected_paths': ['weights.safetensors']})
        discover.return_value = ModelSnapshot('huggingface', 'owner/example-model', 'a' * 40, {'title': 'Example'})
        handoff.return_value = {'model_id': 7, 'model_version_id': 9}
        process_model_import_job(job.pk)
        transfer = ModelFileSyncJob.objects.get(import_job=job)
        self.assertEqual(transfer.status, 'queued')
        self.assertEqual(transfer.selected_paths, ['weights.safetensors'])

    @patch('ingestion.model_imports._send_gui')
    @patch('ingestion.model_imports.discover_huggingface_model')
    @patch('ingestion.model_file_sync.preview_unimported_model')
    def test_changed_huggingface_commit_is_rejected_before_handoff(self, preview, discover, handoff):
        preview.return_value = {'preview': {
            'source_ref': 'a' * 40, 'files': [{'path': 'weights.safetensors'}], 'max_selected_files': 50,
        }}
        job, _ = create_model_import_job({**self.payload, 'source_ref': 'a' * 40, 'selected_paths': ['weights.safetensors']})
        discover.return_value = ModelSnapshot('huggingface', 'owner/example-model', 'b' * 40, {'title': 'Example'})
        with self.assertRaises(ProviderImportError):
            process_model_import_job(job.pk)
        handoff.assert_not_called()
        job.refresh_from_db()
        self.assertEqual(job.error_code, 'MODEL_SOURCE_CHANGED')

    @override_settings(GUI_IMPORT_HMAC_SECRET='test-shared-secret')
    def test_signed_model_job_endpoint(self):
        body = json.dumps(self.payload).encode()
        timestamp = str(int(time.time()))
        signature = hmac.new(b'test-shared-secret', timestamp.encode() + b'.' + body, hashlib.sha256).hexdigest()
        response = Client().post(
            '/api/v1/model-import-jobs/', body, content_type='application/json',
            HTTP_X_DATAHUB_TIMESTAMP=timestamp, HTTP_X_DATAHUB_SIGNATURE=signature,
        )
        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.json()['provider_model_id'], 'owner/example-model')
        self.assertEqual(Client().post('/api/v1/model-import-jobs/', body, content_type='application/json').status_code, 401)

    @patch('ingestion.views.preview_unimported_model')
    @override_settings(GUI_IMPORT_HMAC_SECRET='test-shared-secret')
    def test_signed_preview_does_not_create_job(self, preview):
        preview.return_value = {'metadata': {'title': 'Example'}, 'revision': 'a' * 40,
                                'sources': [], 'preview': None}
        timestamp = str(int(time.time()))
        signature = hmac.new(b'test-shared-secret', timestamp.encode() + b'.', hashlib.sha256).hexdigest()
        url = '/api/v1/model-previews/?provider=huggingface&provider_model_id=owner%2Fexample-model'
        self.assertEqual(Client().get(url).status_code, 401)
        response = Client().get(url, HTTP_X_DATAHUB_TIMESTAMP=timestamp, HTTP_X_DATAHUB_SIGNATURE=signature)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(ModelImportJob.objects.count(), 0)
        preview.assert_called_once_with('huggingface', 'owner/example-model', '')

    @patch('ingestion.model_imports.requests.get')
    @override_settings(HF_TOKEN='hf-test-token')
    def test_huggingface_model_card_and_tags(self, get):
        info_response = Mock(status_code=200)
        info_response.json.return_value = {
            'id': 'owner/example-model', 'sha': 'abc123', 'pipeline_tag': 'text-generation',
            'library_name': 'transformers', 'cardData': {'license': 'apache-2.0', 'language': ['en']},
            'tags': ['text-generation', 'transformers'],
        }
        card_response = MagicMock(status_code=200)
        card_response.__enter__.return_value = card_response
        card_response.iter_content.return_value = [b'# Example model']
        get.side_effect = [info_response, card_response]
        snapshot = discover_huggingface_model('owner/example-model')
        self.assertEqual(snapshot.revision, 'abc123')
        self.assertEqual(snapshot.metadata['model_card'], '# Example model')
        self.assertEqual(snapshot.metadata['license'], 'apache-2.0')
        self.assertEqual(snapshot.metadata['task'], 'text-generation')
        self.assertEqual(get.call_args_list[0].kwargs['headers'], {'Authorization': 'Bearer hf-test-token'})

    @patch('ingestion.model_imports.KaggleProvider._api')
    def test_kaggle_model_card_without_download(self, api_factory):
        api_factory.return_value.model_get.return_value = SimpleNamespace(
            id=16, title='Example model', subtitle='Short summary',
            description='About Model\nLong description.', tags=[SimpleNamespace(name='NLP')],
            instances=[SimpleNamespace(license_name='Apache 2.0', framework='pytorch')],
        )
        snapshot = discover_kaggle_model('owner/example-model')
        self.assertEqual(snapshot.metadata['model_card'], 'About Model\nLong description.')
        self.assertEqual(snapshot.metadata['tags'], ['NLP'])
        self.assertEqual(snapshot.metadata['license'], 'Apache 2.0')
        self.assertEqual(snapshot.metadata['framework'], 'pytorch')
        api_factory.return_value.model_get.assert_called_once_with('owner/example-model')

    @patch('ingestion.model_imports._send_gui')
    @patch('ingestion.model_imports.discover_huggingface_model')
    def test_job_processes_metadata_without_files(self, discover, handoff):
        job, _ = create_model_import_job(self.payload)
        discover.return_value = ModelSnapshot('huggingface', 'owner/example-model', 'abc123', {
            'title': 'Example', 'summary': '', 'model_card': '', 'task': '',
            'framework': '', 'modality': '', 'languages': [], 'tags': [], 'license': '',
        })
        handoff.return_value = {'model_id': 7, 'model_version_id': 9}
        process_model_import_job(job.pk)
        job.refresh_from_db()
        self.assertEqual(job.status, 'succeeded')
        self.assertEqual(job.gui_model_id, 7)
        self.assertEqual(job.attempt_count, 1)

    @patch('ingestion.model_imports.discover_huggingface_model', side_effect=ProviderImportError('PROVIDER_UNAVAILABLE'))
    def test_provider_error_is_recorded(self, discover):
        job, _ = create_model_import_job(self.payload)
        with self.assertRaises(ProviderImportError):
            process_model_import_job(job.pk)
        job.refresh_from_db()
        self.assertEqual(job.status, 'failed')
        self.assertEqual(job.error_code, 'PROVIDER_UNAVAILABLE')
