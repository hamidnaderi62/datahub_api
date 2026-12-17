from django.core.management.base import BaseCommand, CommandError

from ingestion.model_imports import process_model_import_job
from ingestion.models import ModelImportJob
from ingestion.providers import ProviderImportError


class Command(BaseCommand):
    help = 'Process one queued metadata-only model import job.'

    def add_arguments(self, parser):
        parser.add_argument('--job-id', required=True)

    def handle(self, *args, **options):
        try:
            job = process_model_import_job(options['job_id'])
        except ModelImportJob.DoesNotExist as exc:
            raise CommandError('Model import job not found.') from exc
        except ProviderImportError as exc:
            raise CommandError(f'{exc.code}: {exc}') from exc
        self.stdout.write(self.style.SUCCESS(f'model_import_job={job.id} status={job.status}'))
