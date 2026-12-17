from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [('ingestion', '0006_model_file_sync_progress')]

    operations = [
        migrations.AddField(model_name='modelimportjob', name='requested_source_ref', field=models.CharField(blank=True, max_length=500)),
        migrations.AddField(model_name='modelimportjob', name='selected_paths', field=models.JSONField(blank=True, default=list)),
    ]
