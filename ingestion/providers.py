import os
import tempfile
from dataclasses import dataclass
from urllib.parse import quote

import requests
from django.conf import settings


class ProviderImportError(Exception):
    def __init__(self, code, message=''):
        self.code = code
        super().__init__(message or code)


@dataclass(frozen=True)
class ProviderFile:
    path: str
    media_type: str
    download_url: str = ''


@dataclass(frozen=True)
class ProviderSnapshot:
    provider: str
    dataset_id: str
    revision: str
    source_url: str
    license: str
    metadata: dict
    files: tuple


def _request_json(url, **kwargs):
    timeout = kwargs.pop('timeout', settings.PROVIDER_HTTP_TIMEOUT)
    try:
        response = requests.get(url, timeout=timeout, **kwargs)
        response.raise_for_status()
        return response.json()
    except requests.RequestException as exc:
        raise ProviderImportError('PROVIDER_UNAVAILABLE') from exc
    except ValueError as exc:
        raise ProviderImportError('PROVIDER_RESPONSE_INVALID') from exc


class HuggingFaceProvider:
    name = 'huggingface'

    def discover(self, dataset_id):
        metadata = _request_json(f'https://huggingface.co/api/datasets/{quote(dataset_id, safe="/")}')
        revision = str(metadata.get('sha') or metadata.get('lastModified') or 'main')
        siblings = metadata.get('siblings') or []
        files = []
        for sibling in siblings:
            path = sibling.get('rfilename') if isinstance(sibling, dict) else None
            if not path or path.endswith('/'):
                continue
            files.append(ProviderFile(
                path=path,
                media_type='application/octet-stream',
                download_url=(
                    f'https://huggingface.co/datasets/{quote(dataset_id, safe="/")}'
                    f'/resolve/{quote(revision, safe="")}/{quote(path, safe="/")}'
                ),
            ))
        if not files:
            raise ProviderImportError('NO_DATASET_FILES')
        card = metadata.get('cardData') or {}
        license_value = card.get('license', '')
        if isinstance(license_value, list):
            license_value = ', '.join(str(item) for item in license_value)
        normalized = {
            'name': metadata.get('id') or dataset_id,
            'owner': metadata.get('author') or dataset_id.split('/', 1)[0],
            'description': metadata.get('description') or '',
            'license': license_value or '',
            'format': 'mixed',
            'reference_url': f'https://huggingface.co/datasets/{dataset_id}',
            'tags': [tag for tag in metadata.get('tags', []) if isinstance(tag, str)],
        }
        return ProviderSnapshot(
            provider=self.name,
            dataset_id=dataset_id,
            revision=revision,
            source_url=normalized['reference_url'],
            license=str(license_value or ''),
            metadata=normalized,
            files=tuple(files),
        )

    def download(self, provider_file, destination):
        try:
            with requests.get(
                provider_file.download_url,
                stream=True,
                timeout=(10, settings.PROVIDER_HTTP_TIMEOUT),
            ) as response:
                response.raise_for_status()
                advertised_size = response.headers.get('Content-Length')
                if advertised_size and int(advertised_size) > settings.IMPORT_MAX_BYTES:
                    raise ProviderImportError('IMPORT_BYTE_LIMIT_EXCEEDED')
                written = 0
                with open(destination, 'wb') as output:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            written += len(chunk)
                            if written > settings.IMPORT_MAX_BYTES:
                                raise ProviderImportError('IMPORT_BYTE_LIMIT_EXCEEDED')
                            output.write(chunk)
        except ProviderImportError:
            raise
        except (requests.RequestException, ValueError) as exc:
            raise ProviderImportError('PROVIDER_DOWNLOAD_FAILED') from exc


class KaggleProvider:
    name = 'kaggle'

    def _api(self):
        if not settings.KAGGLE_CONFIGURED:
            raise ProviderImportError('KAGGLE_NOT_CONFIGURED')
        try:
            from kaggle.api.kaggle_api_extended import KaggleApi
            api = KaggleApi()
            api.authenticate()
            return api
        except Exception as exc:
            raise ProviderImportError('KAGGLE_AUTH_FAILED') from exc

    def discover(self, dataset_id):
        api = self._api()
        try:
            response = api.dataset_list_files(dataset_id)
            files = getattr(response, 'files', None)
            if files is None:
                files = getattr(response, 'dataset_files', None)
            if files is None and isinstance(response, (list, tuple)):
                files = response
        except Exception as exc:
            raise ProviderImportError('PROVIDER_UNAVAILABLE') from exc
        files = files or ()
        provider_files = tuple(
            ProviderFile(path=str(getattr(item, 'name', item)), media_type='application/octet-stream')
            for item in files
            if str(getattr(item, 'name', item))
        )
        if not provider_files:
            raise ProviderImportError('NO_DATASET_FILES')
        metadata = {
            'name': dataset_id.rsplit('/', 1)[-1],
            'owner': dataset_id.split('/', 1)[0],
            'description': '',
            'license': '',
            'format': 'mixed',
            'reference_url': f'https://www.kaggle.com/datasets/{dataset_id}',
            'tags': [],
        }
        return ProviderSnapshot(
            provider=self.name,
            dataset_id=dataset_id,
            revision='',
            source_url=metadata['reference_url'],
            license='',
            metadata=metadata,
            files=provider_files,
        )

    def download(self, provider_file, destination):
        api = self._api()
        dataset_id = getattr(self, '_dataset_id', None)
        if not dataset_id:
            raise ProviderImportError('KAGGLE_DATASET_CONTEXT_MISSING')
        with tempfile.TemporaryDirectory() as temp_dir:
            try:
                api.dataset_download_file(
                    dataset_id,
                    provider_file.path,
                    path=temp_dir,
                    force=True,
                    quiet=True,
                )
            except Exception as exc:
                raise ProviderImportError('PROVIDER_DOWNLOAD_FAILED') from exc
            downloaded = os.path.join(temp_dir, os.path.basename(provider_file.path))
            if not os.path.exists(downloaded):
                raise ProviderImportError('PROVIDER_FILE_MISSING')
            with open(downloaded, 'rb') as source, open(destination, 'wb') as output:
                written = 0
                while True:
                    chunk = source.read(1024 * 1024)
                    if not chunk:
                        break
                    written += len(chunk)
                    if written > settings.IMPORT_MAX_BYTES:
                        raise ProviderImportError('IMPORT_BYTE_LIMIT_EXCEEDED')
                    output.write(chunk)


def get_provider(provider, dataset_id=None):
    if provider == 'huggingface':
        return HuggingFaceProvider()
    if provider == 'kaggle':
        adapter = KaggleProvider()
        adapter._dataset_id = dataset_id
        return adapter
    raise ProviderImportError('UNSUPPORTED_PROVIDER')
