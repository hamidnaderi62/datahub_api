from django.urls import path

from . import views


urlpatterns = [
    path('import-jobs/', views.create_import_job_view, name='create_import_job'),
    path('import-jobs/<uuid:job_id>/', views.import_job_detail_view, name='import_job_detail'),
    path('model-import-jobs/', views.create_model_import_job_view, name='create_model_import_job'),
    path('model-previews/', views.preview_unimported_model_view, name='preview_unimported_model'),
    path('model-import-jobs/<uuid:job_id>/', views.model_import_job_detail_view, name='model_import_job_detail'),
    path('model-import-jobs/<uuid:job_id>/file-sources/', views.model_file_sources_view, name='model_file_sources'),
    path('model-import-jobs/<uuid:job_id>/files/', views.preview_model_files_view, name='preview_model_files'),
    path('model-file-sync-jobs/', views.create_model_file_sync_job_view, name='create_model_file_sync_job'),
    path('model-file-sync-jobs/<uuid:job_id>/', views.model_file_sync_job_detail_view, name='model_file_sync_job_detail'),
    path('model-file-sync-jobs/<uuid:job_id>/retry/', views.retry_model_file_sync_job_view, name='retry_model_file_sync_job'),
    path('model-file-sync-jobs/<uuid:job_id>/cancel/', views.cancel_model_file_sync_job_view, name='cancel_model_file_sync_job'),
]
