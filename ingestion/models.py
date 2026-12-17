import uuid

from django.db import models


class ProviderDataset(models.Model):
    class Provider(models.TextChoices):
        HUGGINGFACE = 'huggingface', 'Hugging Face'
        KAGGLE = 'kaggle', 'Kaggle'

    provider = models.CharField(max_length=20, choices=Provider.choices)
    provider_dataset_id = models.CharField(max_length=500)
    revision = models.CharField(max_length=255, blank=True)
    source_url = models.URLField(max_length=2000, blank=True)
    license = models.CharField(max_length=255, blank=True)
    metadata = models.JSONField(default=dict, blank=True)
    discovered_at = models.DateTimeField(auto_now=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=('provider', 'provider_dataset_id'),
                name='unique_provider_dataset_identity',
            ),
        ]
        indexes = [
            models.Index(fields=('provider', 'revision')),
        ]

    def __str__(self):
        return f'{self.provider}:{self.provider_dataset_id}'


class ImportJob(models.Model):
    class Status(models.TextChoices):
        QUEUED = 'queued', 'Queued'
        RUNNING = 'running', 'Running'
        SUCCEEDED = 'succeeded', 'Succeeded'
        FAILED = 'failed', 'Failed'
        CANCELLED = 'cancelled', 'Cancelled'

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    request_key = models.CharField(max_length=255, unique=True)
    provider_dataset = models.ForeignKey(
        ProviderDataset,
        on_delete=models.PROTECT,
        related_name='import_jobs',
    )
    owner_user_id = models.PositiveBigIntegerField()
    status = models.CharField(max_length=20, choices=Status.choices, default=Status.QUEUED)
    attempt_count = models.PositiveIntegerField(default=0)
    error_code = models.CharField(max_length=120, blank=True)
    error_message = models.TextField(blank=True)
    gui_dataset_id = models.PositiveBigIntegerField(null=True, blank=True)
    gui_dataset_version_id = models.PositiveBigIntegerField(null=True, blank=True)
    gui_pipeline_run_id = models.PositiveBigIntegerField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    started_at = models.DateTimeField(null=True, blank=True)
    finished_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        ordering = ('-created_at',)
        indexes = [
            models.Index(fields=('status', 'created_at')),
            models.Index(fields=('owner_user_id', 'created_at')),
        ]

    def __str__(self):
        return str(self.id)


class ImportFile(models.Model):
    class Status(models.TextChoices):
        PENDING = 'pending', 'Pending'
        UPLOADING = 'uploading', 'Uploading'
        UPLOADED = 'uploaded', 'Uploaded'
        FAILED = 'failed', 'Failed'

    import_job = models.ForeignKey(ImportJob, on_delete=models.CASCADE, related_name='files')
    provider_path = models.CharField(max_length=2000)
    bucket = models.CharField(max_length=255)
    object_key = models.CharField(max_length=1024)
    byte_size = models.PositiveBigIntegerField(default=0)
    sha256 = models.CharField(max_length=64, blank=True)
    media_type = models.CharField(max_length=255, blank=True)
    status = models.CharField(max_length=20, choices=Status.choices, default=Status.PENDING)
    error_message = models.TextField(blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    uploaded_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=('import_job', 'provider_path'),
                name='unique_import_job_provider_path',
            ),
        ]

    def __str__(self):
        return self.provider_path


class ModelImportJob(models.Model):
    """Durable metadata-only model import, distinct from dataset file jobs."""

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    request_key = models.CharField(max_length=255, unique=True)
    provider = models.CharField(max_length=20, choices=ProviderDataset.Provider.choices)
    provider_model_id = models.CharField(max_length=500)
    owner_user_id = models.PositiveBigIntegerField()
    status = models.CharField(max_length=20, choices=ImportJob.Status.choices, default=ImportJob.Status.QUEUED)
    attempt_count = models.PositiveIntegerField(default=0)
    error_code = models.CharField(max_length=120, blank=True)
    error_message = models.TextField(blank=True)
    revision = models.CharField(max_length=255, blank=True)
    metadata = models.JSONField(default=dict, blank=True)
    requested_source_ref = models.CharField(max_length=500, blank=True)
    selected_paths = models.JSONField(default=list, blank=True)
    gui_model_id = models.PositiveBigIntegerField(null=True, blank=True)
    gui_model_version_id = models.PositiveBigIntegerField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    started_at = models.DateTimeField(null=True, blank=True)
    finished_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        ordering = ('-created_at',)
        indexes = [models.Index(fields=('status', 'created_at'), name='modeljob_status_idx')]

    def __str__(self):
        return f'{self.provider}:{self.provider_model_id}'


class ModelFileSyncJob(models.Model):
    """Optional file transfer for a completed metadata-only model import."""

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    request_key = models.CharField(max_length=255, unique=True)
    import_job = models.ForeignKey(ModelImportJob, on_delete=models.PROTECT, related_name='file_sync_jobs')
    source_ref = models.CharField(max_length=500)
    selected_paths = models.JSONField(default=list)
    redistribution_confirmed = models.BooleanField(default=False)
    status = models.CharField(max_length=20, choices=ImportJob.Status.choices, default=ImportJob.Status.QUEUED)
    attempt_count = models.PositiveIntegerField(default=0)
    error_code = models.CharField(max_length=120, blank=True)
    error_message = models.TextField(blank=True)
    manifest = models.JSONField(default=list, blank=True)
    total_bytes = models.PositiveBigIntegerField(default=0)
    current_file = models.CharField(max_length=1000, blank=True)
    handoff_started_at = models.DateTimeField(null=True, blank=True)
    lease_token = models.CharField(max_length=36, blank=True)
    lease_expires_at = models.DateTimeField(null=True, blank=True)
    heartbeat_at = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    started_at = models.DateTimeField(null=True, blank=True)
    finished_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        ordering = ('-created_at',)
        indexes = [
            models.Index(fields=('status', 'created_at'), name='modelfile_status_idx'),
            models.Index(fields=('status', 'lease_expires_at'), name='modelfile_lease_idx'),
        ]

    def __str__(self):
        return f'{self.import_job.provider}:{self.import_job.provider_model_id} files'
