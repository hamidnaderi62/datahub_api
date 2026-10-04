from django.core.management.base import BaseCommand, CommandError

from ingestion.models import ImportJob
from ingestion.runner import process_import_job
from ingestion.providers import ProviderImportError


class Command(BaseCommand):
    help = 'Process one queued provider import job.'

    def add_arguments(self, parser):
        parser.add_argument('--job-id', required=True)

    def handle(self, *args, **options):
        try:
            job = process_import_job(options['job_id'])
        except ImportJob.DoesNotExist as exc:
            raise CommandError('Import job not found.') from exc
        except ProviderImportError as exc:
            raise CommandError(f'{exc.code}: {exc}') from exc
        self.stdout.write(self.style.SUCCESS(f'import_job={job.id} status={job.status}'))
