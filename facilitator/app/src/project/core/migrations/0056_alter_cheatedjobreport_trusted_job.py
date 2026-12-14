import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("core", "0055_clear_malformed_job_uploads"),
    ]

    operations = [
        migrations.AlterField(
            model_name="cheatedjobreport",
            name="trusted_job",
            field=models.ForeignKey(
                help_text="The trusted job this cheat report is filed against",
                null=True,
                on_delete=django.db.models.deletion.PROTECT,
                related_name="cheat_reports_against",
                to="core.job",
            ),
        ),
    ]
