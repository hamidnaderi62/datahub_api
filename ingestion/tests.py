import hashlib
import hmac
import json
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

import requests

from django.core.exceptions import ValidationError
from django.test import Client, TestCase, override_settings

from .models import ImportJob
from .services import create_import_job
from .providers import HuggingFaceProvider, ProviderImportError, get_provider


class ImportJobTests(TestCase):
    payload = {
        'request_key': 'gui-import-001',
        'provider': 'huggingface',
        'provider_dataset_id': 'owner/example-dataset',
        'owner_user_id': 42,
        'revision': 'abc123',
        'source_url': 'https://huggingface.co/datasets/owner/example-dataset',
        'metadata': {'name': 'Example dataset'},
    }

    def test_create_is_idempotent_for_same_request(self):
        first, created = create_import_job(self.payload)
        second, retried = create_import_job(self.payload)

        self.assertTrue(created)
        self.assertFalse(retried)
        self.assertEqual(first.pk, second.pk)
        self.assertEqual(ImportJob.objects.count(), 1)

    def test_request_key_cannot_change_identity(self):
        create_import_job(self.payload)
        changed = {**self.payload, 'provider_dataset_id': 'owner/other-dataset'}

        with self.assertRaises(ValidationError):
            create_import_job(changed)

    @override_settings(GUI_IMPORT_HMAC_SECRET='test-shared-secret')
    def test_signed_endpoint_creates_job(self):
        body = json.dumps(self.payload, separators=(',', ':')).encode()
        timestamp = str(int(time.time()))
        signature = hmac.new(
            b'test-shared-secret',
            timestamp.encode() + b'.' + body,
            hashlib.sha256,
        ).hexdigest()
        client = Client()

        response = client.post(
            '/api/v1/import-jobs/',
            body,
            content_type='application/json',
            HTTP_X_DATAHUB_TIMESTAMP=timestamp,
            HTTP_X_DATAHUB_SIGNATURE=signature,
        )

        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.json()['provider'], 'huggingface')

    @override_settings(GUI_IMPORT_HMAC_SECRET='test-shared-secret')
    def test_endpoint_rejects_invalid_signature(self):
        client = Client()

        response = client.post(
            '/api/v1/import-jobs/',
            json.dumps(self.payload),
            content_type='application/json',
            HTTP_X_DATAHUB_TIMESTAMP=str(int(time.time())),
            HTTP_X_DATAHUB_SIGNATURE='bad',
        )

        self.assertEqual(response.status_code, 401)

    @override_settings(GUI_IMPORT_HMAC_SECRET='test-shared-secret', IMPORT_MAX_REQUEST_BYTES=8)
    def test_endpoint_rejects_oversized_request_before_parsing(self):
        client = Client()
        response = client.post(
            '/api/v1/import-jobs/',
            b'{"too":"large"}',
            content_type='application/json',
            HTTP_X_DATAHUB_TIMESTAMP=str(int(time.time())),
            HTTP_X_DATAHUB_SIGNATURE='unused',
        )

        self.assertEqual(response.status_code, 413)

    @override_settings(GUI_IMPORT_HMAC_SECRET='test-shared-secret')
    def test_endpoint_requires_json_content_type(self):
        client = Client()
        response = client.post(
            '/api/v1/import-jobs/',
            b'not-json',
            content_type='text/plain',
            HTTP_X_DATAHUB_TIMESTAMP=str(int(time.time())),
            HTTP_X_DATAHUB_SIGNATURE='unused',
        )

        self.assertEqual(response.status_code, 415)


class ProviderTests(TestCase):
    @patch('ingestion.providers.requests.get')
    @override_settings(HF_TOKEN='hf-test-token')
    def test_huggingface_discovery_sends_optional_token(self, get):
        response = Mock(status_code=200)
        response.json.return_value = {
            'id': 'owner/demo', 'sha': 'abc123', 'siblings': [{'rfilename': 'data.csv'}],
            'cardData': {}, 'tags': [],
        }
        get.return_value = response

        snapshot = HuggingFaceProvider().discover('owner/demo')

        self.assertEqual(snapshot.files[0].path, 'data.csv')
        self.assertEqual(get.call_args.kwargs['headers'], {'Authorization': 'Bearer hf-test-token'})

    @patch('ingestion.providers.requests.get')
    def test_huggingface_unauthorized_is_actionable(self, get):
        response = Mock(status_code=401)
        response.raise_for_status.side_effect = requests.HTTPError(response=response)
        get.return_value = response

        with self.assertRaises(ProviderImportError) as error:
            HuggingFaceProvider().discover('private/dataset')

        self.assertEqual(error.exception.code, 'PROVIDER_AUTH_REQUIRED')

    @patch('ingestion.providers.KaggleProvider._api')
    def test_kaggle_card_description_and_keywords_are_preserved(self, api_factory):
        api = Mock()
        api.dataset_view.return_value = SimpleNamespace(
            title='Mental Health Dataset',
            description='About Dataset\nThis is the Kaggle card description.',
            keywords=[{'name': 'health'}, {'name': 'NLP'}, {'name': 'health'}],
            ownerName='imtkaggleteam',
            licenseName='CC BY-NC-SA 4.0',
        )
        api.dataset_list_files.return_value = SimpleNamespace(
            files=[SimpleNamespace(name='data.csv')],
        )
        api_factory.return_value = api

        snapshot = get_provider('kaggle', 'imtkaggleteam/mental-health').discover(
            'imtkaggleteam/mental-health'
        )

        self.assertEqual(snapshot.metadata['name'], 'Mental Health Dataset')
        self.assertIn('About Dataset', snapshot.metadata['description'])
        self.assertEqual(snapshot.metadata['tags'], ['health', 'NLP'])
        self.assertEqual(snapshot.metadata['license'], 'CC BY-NC-SA 4.0')
        self.assertEqual(snapshot.license, 'CC BY-NC-SA 4.0')

    @patch('ingestion.providers.KaggleProvider._api')
    def test_kaggle_current_sdk_card_endpoint_is_supported(self, api_factory):
        api = Mock()
        api.dataset_view.side_effect = AttributeError('legacy method is unavailable')
        client = Mock()
        context = MagicMock()
        context.__enter__.return_value = client
        api.build_kaggle_client.return_value = context
        client.datasets.dataset_api_client.get_dataset.return_value = SimpleNamespace(
            title='Current SDK Dataset',
            description='About Dataset from the generated Kaggle SDK.',
            tags=[{'name': 'health'}, {'name': 'public health'}],
            owner_ref='owner',
            license_name='CC0: Public Domain',
        )
        api.dataset_list_files.return_value = SimpleNamespace(
            files=[SimpleNamespace(name='data.csv')],
        )
        api_factory.return_value = api

        snapshot = get_provider('kaggle', 'owner/example').discover('owner/example')

        self.assertEqual(snapshot.metadata['description'], 'About Dataset from the generated Kaggle SDK.')
        self.assertEqual(snapshot.metadata['tags'], ['health', 'public health'])
        self.assertEqual(snapshot.metadata['license'], 'CC0: Public Domain')
        request = client.datasets.dataset_api_client.get_dataset.call_args.args[0]
        self.assertEqual(request.owner_slug, 'owner')
        self.assertEqual(request.dataset_slug, 'example')
