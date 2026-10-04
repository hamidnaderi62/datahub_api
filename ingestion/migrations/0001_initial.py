import uuid

import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    initial = True

    dependencies = []

    operations = [
        migrations.CreateModel(
            name='ProviderDataset',
            fields=[
                ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('provider', models.CharField(choices=[('huggingface', 'Hugging Face'), ('kaggle', 'Kaggle')], max_length=20)),
                ('provider_dataset_id', models.CharField(max_length=500)),
                ('revision', models.CharField(blank=True, max_length=255)),
                ('source_url', models.URLField(blank=True, max_length=2000)),
                ('license', models.CharField(blank=True, max_length=255)),
                ('metadata', models.JSONField(blank=True, default=dict)),
                ('discovered_at', models.DateTimeField(auto_now=True)),
            ],
            options={
                'indexes': [models.Index(fields=['provider', 'revision'], name='ingestion_p_provider_6f7b33_idx')],
                'constraints': [models.UniqueConstraint(fields=('provider', 'provider_dataset_id'), name='unique_provider_dataset_identity')],
            },
        ),
        migrations.CreateModel(
            name='ImportJob',
            fields=[
                ('id', models.UUIDField(default=uuid.uuid4, editable=False, primary_key=True, serialize=False)),
                ('request_key', models.CharField(max_length=255, unique=True)),
                ('owner_user_id', models.PositiveBigIntegerField()),
                ('status', models.CharField(choices=[('queued', 'Queued'), ('running', 'Running'), ('succeeded', 'Succeeded'), ('failed', 'Failed'), ('cancelled', 'Cancelled')], default='queued', max_length=20)),
                ('attempt_count', models.PositiveIntegerField(default=0)),
                ('error_code', models.CharField(blank=True, max_length=120)),
                ('error_message', models.TextField(blank=True)),
                ('gui_dataset_id', models.PositiveBigIntegerField(blank=True, null=True)),
                ('gui_dataset_version_id', models.PositiveBigIntegerField(blank=True, null=True)),
                ('gui_pipeline_run_id', models.PositiveBigIntegerField(blank=True, null=True)),
                ('created_at', models.DateTimeField(auto_now_add=True)),
                ('started_at', models.DateTimeField(blank=True, null=True)),
                ('finished_at', models.DateTimeField(blank=True, null=True)),
                ('provider_dataset', models.ForeignKey(on_delete=django.db.models.deletion.PROTECT, related_name='import_jobs', to='ingestion.providerdataset')),
            ],
            options={
                'ordering': ('-created_at',),
                'indexes': [
                    models.Index(fields=['status', 'created_at'], name='ingestion_i_status_44b2fb_idx'),
                    models.Index(fields=['owner_user_id', 'created_at'], name='ingestion_i_owner_u_40e3a8_idx'),
                ],
            },
        ),
        migrations.CreateModel(
            name='ImportFile',
            fields=[
                ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('provider_path', models.CharField(max_length=2000)),
                ('bucket', models.CharField(max_length=255)),
                ('object_key', models.CharField(max_length=1024)),
                ('byte_size', models.PositiveBigIntegerField(default=0)),
                ('sha256', models.CharField(blank=True, max_length=64)),
                ('media_type', models.CharField(blank=True, max_length=255)),
                ('status', models.CharField(choices=[('pending', 'Pending'), ('uploading', 'Uploading'), ('uploaded', 'Uploaded'), ('failed', 'Failed')], default='pending', max_length=20)),
                ('error_message', models.TextField(blank=True)),
                ('created_at', models.DateTimeField(auto_now_add=True)),
                ('uploaded_at', models.DateTimeField(blank=True, null=True)),
                ('import_job', models.ForeignKey(on_delete=django.db.models.deletion.CASCADE, related_name='files', to='ingestion.importjob')),
            ],
            options={
                'constraints': [models.UniqueConstraint(fields=('import_job', 'provider_path'), name='unique_import_job_provider_path')],
            },
        ),
    ]
