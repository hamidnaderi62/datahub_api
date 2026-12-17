from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [('ingestion', '0004_model_file_sync_job')]

    operations = [
        migrations.AddField(
            model_name='modelfilesyncjob', name='lease_token',
            field=models.CharField(max_length=36, blank=True),
        ),
        migrations.AddField(
            model_name='modelfilesyncjob', name='lease_expires_at',
            field=models.DateTimeField(null=True, blank=True),
        ),
        migrations.AddField(
            model_name='modelfilesyncjob', name='heartbeat_at',
            field=models.DateTimeField(null=True, blank=True),
        ),
        migrations.AddIndex(
            model_name='modelfilesyncjob',
            index=models.Index(fields=['status', 'lease_expires_at'], name='modelfile_lease_idx'),
        ),
    ]
