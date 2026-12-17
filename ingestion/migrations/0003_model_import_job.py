import uuid
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [('ingestion', '0002_rename_ingestion_indexes')]

    operations = [
        migrations.CreateModel(
            name='ModelImportJob',
            fields=[
                ('id', models.UUIDField(default=uuid.uuid4, editable=False, primary_key=True, serialize=False)),
                ('request_key', models.CharField(max_length=255, unique=True)),
                ('provider', models.CharField(choices=[('huggingface', 'Hugging Face'), ('kaggle', 'Kaggle')], max_length=20)),
                ('provider_model_id', models.CharField(max_length=500)),
                ('owner_user_id', models.PositiveBigIntegerField()),
                ('status', models.CharField(choices=[('queued', 'Queued'), ('running', 'Running'), ('succeeded', 'Succeeded'), ('failed', 'Failed'), ('cancelled', 'Cancelled')], default='queued', max_length=20)),
                ('attempt_count', models.PositiveIntegerField(default=0)),
                ('error_code', models.CharField(blank=True, max_length=120)),
                ('error_message', models.TextField(blank=True)),
                ('revision', models.CharField(blank=True, max_length=255)),
                ('metadata', models.JSONField(blank=True, default=dict)),
                ('gui_model_id', models.PositiveBigIntegerField(blank=True, null=True)),
                ('gui_model_version_id', models.PositiveBigIntegerField(blank=True, null=True)),
                ('created_at', models.DateTimeField(auto_now_add=True)),
                ('started_at', models.DateTimeField(blank=True, null=True)),
                ('finished_at', models.DateTimeField(blank=True, null=True)),
            ],
            options={'ordering': ('-created_at',)},
        ),
        migrations.AddIndex(model_name='modelimportjob', index=models.Index(fields=['status', 'created_at'], name='modeljob_status_idx')),
    ]
