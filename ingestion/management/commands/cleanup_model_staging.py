from django.core.management.base import BaseCommand, CommandError

from ingestion.model_storage_cleanup import cleanup_model_staging


class Command(BaseCommand):
    help = 'Report or clean old, unreferenced model staging objects (dry-run by default).'

    def add_arguments(self, parser):
        parser.add_argument('--older-than-days', type=int, default=7)
        parser.add_argument('--max-jobs', type=int, default=100)
        parser.add_argument('--include-multipart', action='store_true')
        parser.add_argument('--execute', action='store_true', help='Delete eligible objects and abort old multipart uploads.')

    def handle(self, *args, **options):
        try:
            report = cleanup_model_staging(
                older_than_days=options['older_than_days'], max_items=options['max_jobs'],
                include_multipart=options['include_multipart'], execute=options['execute'],
            )
        except Exception as exc:
            # Fail closed on DB/S3 errors. Do not expose signed URLs or secrets.
            raise CommandError(f'Model staging cleanup stopped: {type(exc).__name__}') from exc
        self.stdout.write(' '.join(f'{name}={value}' for name, value in report.items()))
