from django.urls import path

from . import views


urlpatterns = [
    path('import-jobs/', views.create_import_job_view, name='create_import_job'),
    path('import-jobs/<uuid:job_id>/', views.import_job_detail_view, name='import_job_detail'),
]
