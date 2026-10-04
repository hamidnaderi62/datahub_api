import hashlib
import hmac
import json
import time
from unittest.mock import patch

from django.core.exceptions import ValidationError
from django.test import Client, TestCase, override_settings

from .models import ImportJob
from .services import create_import_job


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
