from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [('ingestion', '0005_model_file_sync_lease')]

    operations = [
        migrations.AddField(
            model_name='modelfilesyncjob', name='total_bytes',
            field=models.PositiveBigIntegerField(default=0),
        ),
        migrations.AddField(
            model_name='modelfilesyncjob', name='current_file',
            field=models.CharField(max_length=1000, blank=True),
        ),
        migrations.AddField(
            model_name='modelfilesyncjob', name='handoff_started_at',
            field=models.DateTimeField(null=True, blank=True),
        ),
    ]
