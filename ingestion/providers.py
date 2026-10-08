import os
import shutil
import tarfile
import tempfile
import zipfile
from dataclasses import dataclass
from pathlib import Path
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
    except requests.HTTPError as exc:
        status = exc.response.status_code if exc.response is not None else 0
        if status in (401, 403):
            raise ProviderImportError(
                'PROVIDER_AUTH_REQUIRED',
                'Hugging Face requires a valid HF_TOKEN with read access, and gated dataset access must be accepted.',
            ) from exc
        if status == 404:
            raise ProviderImportError('DATASET_NOT_FOUND') from exc
        if status == 429:
            raise ProviderImportError('PROVIDER_RATE_LIMITED') from exc
        raise ProviderImportError('PROVIDER_UNAVAILABLE') from exc
    except requests.RequestException as exc:
        raise ProviderImportError('PROVIDER_UNAVAILABLE') from exc
    except ValueError as exc:
        raise ProviderImportError('PROVIDER_RESPONSE_INVALID') from exc


class HuggingFaceProvider:
    name = 'huggingface'

    @staticmethod
    def _headers():
        token = getattr(settings, 'HF_TOKEN', '')
        return {'Authorization': f'Bearer {token}'} if token else {}

    def discover(self, dataset_id):
        metadata = _request_json(
            f'https://huggingface.co/api/datasets/{quote(dataset_id, safe="/")}',
            headers=self._headers(),
        )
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
                headers=self._headers(),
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
        except requests.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else 0
            if status in (401, 403):
                raise ProviderImportError(
                    'PROVIDER_AUTH_REQUIRED',
                    'Hugging Face requires a valid HF_TOKEN with read access, and gated dataset access must be accepted.',
                ) from exc
            if status == 404:
                raise ProviderImportError('DATASET_FILE_NOT_FOUND') from exc
            if status == 429:
                raise ProviderImportError('PROVIDER_RATE_LIMITED') from exc
            raise ProviderImportError('PROVIDER_DOWNLOAD_FAILED') from exc
        except (requests.RequestException, ValueError) as exc:
            raise ProviderImportError('PROVIDER_DOWNLOAD_FAILED') from exc


def _regular_files(root):
    return [
        path for path in Path(root).rglob('*')
        if path.is_file() and not path.name.endswith(('.part', '.tmp'))
    ]


def _safe_archive_member(archive_path, target_name, destination):
    """Copy a requested member from a Kaggle archive without path traversal."""
    members = []
    try:
        if zipfile.is_zipfile(archive_path):
            with zipfile.ZipFile(archive_path) as archive:
                members = [
                    member for member in archive.infolist()
                    if not member.is_dir() and Path(member.filename).name == target_name
                ]
                if not members:
                    data_members = [member for member in archive.infolist() if not member.is_dir()]
                    if len(data_members) == 1:
                        members = data_members
                if not members:
                    return False
                member = members[0]
                with archive.open(member) as source, open(destination, 'wb') as output:
                    shutil.copyfileobj(source, output)
                return True
        if tarfile.is_tarfile(archive_path):
            with tarfile.open(archive_path) as archive:
                members = [
                    member for member in archive.getmembers()
                    if member.isfile() and Path(member.name).name == target_name
                ]
                if not members:
                    data_members = [member for member in archive.getmembers() if member.isfile()]
                    if len(data_members) == 1:
                        members = data_members
                if not members:
                    return False
                source = archive.extractfile(members[0])
                if source is None:
                    return False
                with source, open(destination, 'wb') as output:
                    shutil.copyfileobj(source, output)
                return True
    except (OSError, tarfile.TarError, zipfile.BadZipFile):
        return False
    return False


class KaggleProvider:
    name = 'kaggle'

    @staticmethod
    def _field(value, *names, default=''):
        for name in names:
            if isinstance(value, dict):
                candidate = value.get(name)
            else:
                candidate = getattr(value, name, None)
            if candidate not in (None, ''):
                return candidate
        return default

    @classmethod
    def _normalise_tags(cls, value):
        if isinstance(value, str):
            values = value.replace(';', ',').split(',')
        elif isinstance(value, (list, tuple, set)):
            values = value
        else:
            values = []
        tags = []
        seen = set()
        for item in values:
            if isinstance(item, dict):
                item = item.get('name') or item.get('slug') or ''
            else:
                item = getattr(item, 'name', item)
            tag = str(item).strip()
            key = tag.casefold()
            if tag and key not in seen:
                seen.add(key)
                tags.append(tag[:100])
        return tags[:50]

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

    @staticmethod
    def _card(api, dataset_id):
        """Return Kaggle's public dataset card using the installed SDK."""
        dataset_view = getattr(api, 'dataset_view', None)
        if callable(dataset_view):
            try:
                return dataset_view(dataset_id)
            except Exception:
                pass

        # Current kaggle-api releases expose the card endpoint through the
        # generated SDK client instead of KaggleApi.dataset_view().
        try:
            from kagglesdk.datasets.types.dataset_api_service import ApiGetDatasetRequest

            owner_slug, dataset_slug = dataset_id.split('/', 1)
            with api.build_kaggle_client() as client:
                request = ApiGetDatasetRequest()
                request.owner_slug = owner_slug
                request.dataset_slug = dataset_slug
                return client.datasets.dataset_api_client.get_dataset(request)
        except (ImportError, ValueError, AttributeError, OSError):
            return None
        except Exception:
            return None

    def discover(self, dataset_id):
        api = self._api()
        # The card contains the About Dataset description, title, license,
        # owner and tags shown by Kaggle's web UI.
        card = self._card(api, dataset_id)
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
        card_description = self._field(card, 'description', 'about', 'overview', default='')
        card_tags = self._normalise_tags(
            self._field(card, 'keywords', 'tags', default=[])
        )
        metadata = {
            'name': self._field(card, 'title', 'name', default=dataset_id.rsplit('/', 1)[-1]),
            'owner': self._field(
                card,
                'ownerName',
                'ownerSlug',
                'owner_name',
                'owner_ref',
                'owner',
                default=dataset_id.split('/', 1)[0],
            ),
            'description': str(card_description or ''),
            'license': str(self._field(card, 'licenseName', 'license_name', 'license', default='') or ''),
            'format': 'mixed',
            'reference_url': f'https://www.kaggle.com/datasets/{dataset_id}',
            'tags': card_tags,
        }
        return ProviderSnapshot(
            provider=self.name,
            dataset_id=dataset_id,
            revision='',
            source_url=metadata['reference_url'],
            license=metadata['license'],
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
                raise ProviderImportError(
                    'PROVIDER_DOWNLOAD_FAILED', f'Kaggle file: {provider_file.path}'
                ) from exc
            downloaded = os.path.join(temp_dir, os.path.basename(provider_file.path))
            if not os.path.exists(downloaded):
                # Kaggle may preserve nested paths or return an extracted file
                # under a generated directory. Locate the requested basename
                # before declaring the download missing.
                target_name = os.path.basename(provider_file.path)
                candidates = [path for path in _regular_files(temp_dir) if path.name == target_name]
                if candidates:
                    downloaded = str(candidates[0])
                else:
                    # Some Kaggle datasets return a ZIP/TAR payload even when
                    # a single member was requested. Extract only the matching
                    # member; never extract untrusted paths to the workspace.
                    archives = [
                        path for path in _regular_files(temp_dir)
                        if path.suffix.lower() in {'.zip', '.tar', '.gz', '.tgz', '.bz2'}
                    ]
                    extracted = os.path.join(temp_dir, 'extracted-file')
                    if archives and _safe_archive_member(archives[0], target_name, extracted):
                        downloaded = extracted
                    else:
                        non_archives = [
                            path for path in _regular_files(temp_dir)
                            if path.suffix.lower() not in {'.zip', '.tar', '.gz', '.tgz', '.bz2'}
                        ]
                        if len(non_archives) == 1:
                            # The provider may sanitize a filename; a single
                            # non-metadata artifact is still unambiguous here.
                            downloaded = str(non_archives[0])
            if not os.path.exists(downloaded):
                raise ProviderImportError(
                    'PROVIDER_FILE_MISSING', f'Kaggle file: {provider_file.path}'
                )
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
