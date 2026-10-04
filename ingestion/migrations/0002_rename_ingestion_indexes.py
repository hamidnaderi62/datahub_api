from django.db import migrations


class Migration(migrations.Migration):
    dependencies = [
        ('ingestion', '0001_initial'),
    ]

    operations = [
        migrations.RenameIndex(
            model_name='importjob',
            new_name='ingestion_i_status_a3832c_idx',
            old_name='ingestion_i_status_44b2fb_idx',
        ),
        migrations.RenameIndex(
            model_name='importjob',
            new_name='ingestion_i_owner_u_8b702e_idx',
            old_name='ingestion_i_owner_u_40e3a8_idx',
        ),
        migrations.RenameIndex(
            model_name='providerdataset',
            new_name='ingestion_p_provide_0ac864_idx',
            old_name='ingestion_p_provider_6f7b33_idx',
        ),
    ]
