import uuid

from django.db import migrations, models
import django.db.models.deletion


class Migration(migrations.Migration):
    dependencies = [('ingestion', '0003_model_import_job')]

    operations = [
        migrations.CreateModel(
            name='ModelFileSyncJob',
            fields=[
                ('id', models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False, serialize=False)),
                ('request_key', models.CharField(max_length=255, unique=True)),
                ('source_ref', models.CharField(max_length=500)),
                ('selected_paths', models.JSONField(default=list)),
                ('redistribution_confirmed', models.BooleanField(default=False)),
                ('status', models.CharField(max_length=20, choices=[('queued', 'Queued'), ('running', 'Running'), ('succeeded', 'Succeeded'), ('failed', 'Failed'), ('cancelled', 'Cancelled')], default='queued')),
                ('attempt_count', models.PositiveIntegerField(default=0)),
                ('error_code', models.CharField(max_length=120, blank=True)),
                ('error_message', models.TextField(blank=True)),
                ('manifest', models.JSONField(default=list, blank=True)),
                ('created_at', models.DateTimeField(auto_now_add=True)),
                ('started_at', models.DateTimeField(blank=True, null=True)),
                ('finished_at', models.DateTimeField(blank=True, null=True)),
                ('import_job', models.ForeignKey(on_delete=django.db.models.deletion.PROTECT, related_name='file_sync_jobs', to='ingestion.modelimportjob')),
            ],
            options={'ordering': ('-created_at',)},
        ),
        migrations.AddIndex(model_name='modelfilesyncjob', index=models.Index(fields=['status', 'created_at'], name='modelfile_status_idx')),
    ]
