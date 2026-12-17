from django.core.management.base import BaseCommand, CommandError

from ingestion.model_file_sync import process_model_file_sync_job
from ingestion.models import ModelFileSyncJob
from ingestion.providers import ProviderImportError


class Command(BaseCommand):
    help = 'Transfer selected model files to S3 after a successful metadata import.'

    def add_arguments(self, parser):
        parser.add_argument('--job-id', required=True)

    def handle(self, *args, **options):
        try:
            job = process_model_file_sync_job(options['job_id'])
        except ModelFileSyncJob.DoesNotExist as exc:
            raise CommandError('Model file-sync job not found.') from exc
        except ProviderImportError as exc:
            raise CommandError(f'{exc.code}: {exc}') from exc
        self.stdout.write(self.style.SUCCESS(f'model_file_sync_job={job.id} status={job.status}'))
