from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ('adb_label_studio', '0002_upstream_storage_links'),
    ]

    operations = [
        migrations.AlterField(
            model_name='aperturedbimportstorage',
            name='constraints',
            field=models.TextField(blank=True, help_text='ApertureDB FindImage constraints (see https://docs.aperturedata.io/query-reference/parameters/constraints)', null=True, verbose_name='constraints'),
        ),
        migrations.AlterField(
            model_name='aperturedbimportstorage',
            name='pred_constraints',
            field=models.TextField(blank=True, help_text='ApertureDB constraints on bounding box predictions (see https://docs.aperturedata.io/query-reference/parameters/constraints)', null=True, verbose_name='constraints'),
        ),
    ]
