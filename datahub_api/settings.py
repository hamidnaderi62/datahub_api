import os
from pathlib import Path
from datetime import timedelta

# Build paths inside the project like this: BASE_DIR / 'subdir'.
BASE_DIR = Path(__file__).resolve().parent.parent


# Quick-start development settings - unsuitable for production
# See https://docs.djangoproject.com/en/5.0/howto/deployment/checklist/

# SECURITY WARNING: keep the secret key used in production secret!
SECRET_KEY = os.environ.get('SECRET_KEY')
if not SECRET_KEY:
    raise RuntimeError('SECRET_KEY must be configured')

# SECURITY WARNING: don't run with debug turned on in production!
DEBUG = os.environ.get('DEBUG', 'false').lower() in {'1', 'true', 'yes', 'on'}

ALLOWED_HOSTS = [host.strip() for host in os.environ.get(
    'ALLOWED_HOSTS', 'localhost,127.0.0.1'
).split(',') if host.strip()]


# Application definition

INSTALLED_APPS = [
    'django.contrib.admin',
    'django.contrib.auth',
    'django.contrib.contenttypes',
    'django.contrib.sessions',
    'django.contrib.messages',
    'django.contrib.staticfiles',
    'rest_framework',
    #'rest_framework.authtoken',
    'drf_spectacular',

    'taggit',
    'dataset.apps.PretermDeliveryConfig',
    'ingestion.apps.IngestionConfig',
]

MIDDLEWARE = [
    'django.middleware.security.SecurityMiddleware',
    'django.contrib.sessions.middleware.SessionMiddleware',
    'django.middleware.common.CommonMiddleware',
    'django.middleware.csrf.CsrfViewMiddleware',
    'django.contrib.auth.middleware.AuthenticationMiddleware',
    'django.contrib.messages.middleware.MessageMiddleware',
    'django.middleware.clickjacking.XFrameOptionsMiddleware',
]

ROOT_URLCONF = 'datahub_api.urls'

TEMPLATES = [
    {
        'BACKEND': 'django.template.backends.django.DjangoTemplates',
        'DIRS': [BASE_DIR / 'templates']
        ,
        'APP_DIRS': True,
        'OPTIONS': {
            'context_processors': [
                'django.template.context_processors.debug',
                'django.template.context_processors.request',
                'django.contrib.auth.context_processors.auth',
                'django.contrib.messages.context_processors.messages',
            ],
        },
    },
]

WSGI_APPLICATION = 'datahub_api.wsgi.application'


# Database
# https://docs.djangoproject.com/en/5.0/ref/settings/#databases

#DATABASES = {
#    'default': {
#        'ENGINE': 'django.db.backends.sqlite3',
#        'NAME': BASE_DIR / 'db.sqlite3',
#    }
#}


# local
DATABASES = {
    "default": {
        "ENGINE": os.environ.get('DATABASE_ENGINE', 'django.db.backends.postgresql'),
        "NAME": os.environ.get('DATABASE_NAME', 'datahub'),
        "USER": os.environ.get('DATABASE_USER', 'datahub'),
        "PASSWORD": os.environ.get('DATABASE_PASSWORD', ''),
        "HOST": os.environ.get('DATABASE_HOST', '127.0.0.1'),
        "PORT": os.environ.get('DATABASE_PORT', '5432'),
        "CONN_MAX_AGE": int(os.environ.get('DATABASE_CONN_MAX_AGE', '60')),
    }
}



# Password validation
# https://docs.djangoproject.com/en/5.0/ref/settings/#auth-password-validators

AUTH_PASSWORD_VALIDATORS = [
    {
        'NAME': 'django.contrib.auth.password_validation.UserAttributeSimilarityValidator',
    },
    {
        'NAME': 'django.contrib.auth.password_validation.MinimumLengthValidator',
    },
    {
        'NAME': 'django.contrib.auth.password_validation.CommonPasswordValidator',
    },
    {
        'NAME': 'django.contrib.auth.password_validation.NumericPasswordValidator',
    },
]


# Internationalization
# https://docs.djangoproject.com/en/5.0/topics/i18n/

LANGUAGE_CODE = 'en-us'

TIME_ZONE = 'UTC'

USE_I18N = True

USE_TZ = True


# Static files (CSS, JavaScript, Images)
# https://docs.djangoproject.com/en/5.0/howto/static-files/

STATIC_URL = 'static/'
MEDIA_URL = 'media/'
MEDIA_ROOT = os.path.join(BASE_DIR, 'media')

# Default primary key field type
# https://docs.djangoproject.com/en/5.0/ref/settings/#default-auto-field

DEFAULT_AUTO_FIELD = 'django.db.models.BigAutoField'

REST_FRAMEWORK = {
    'DEFAULT_AUTHENTICATION_CLASSES': [
        # 'rest_framework.authentication.TokenAuthentication',
        'rest_framework_simplejwt.authentication.JWTAuthentication',
    ],
    # ModelView
    'DEFAULT_PAGINATION_CLASS': 'rest_framework.pagination.LimitOffsetPagination',
    'PAGE_SIZE': 2,

    'DEFAULT_SCHEMA_CLASS': 'drf_spectacular.openapi.AutoSchema',
    'DEFAULT_PERMISSION_CLASSES': [
        'rest_framework.permissions.IsAuthenticated',
    ],
}

SIMPLE_JWT = {
    "ACCESS_TOKEN_LIFETIME": timedelta(minutes=60),
    "REFRESH_TOKEN_LIFETIME": timedelta(days=1),
}

SPECTACULAR_SETTINGS = {
    'TITLE': 'DataHub API',
    'DESCRIPTION': 'API doc for datahub project',
    'VERSION': '1.0.0',
    'SERVE_INCLUDE_SCHEMA': False,
    'COMPONENT_SPLIT_REQUEST': True
}

STORAGES = {
    "default": {
        "BACKEND": "django.core.files.storage.FileSystemStorage",
        # "BACKEND": "storages.backends.s3boto3.S3Boto3Storage",
    },
    "staticfiles": {
        "BACKEND": "django.contrib.staticfiles.storage.StaticFilesStorage",
    },
}

# Cloud Storage Configuration
CLOUD_STORAGE_CONFIG = {
    'S3_ENDPOINT': os.environ.get('S3_ENDPOINT', ''),
    'ACCESS_KEY': os.environ.get('S3_ACCESS_KEY', ''),
    'SECRET_KEY': os.environ.get('S3_SECRET_KEY', ''),
    'REGION': os.environ.get('S3_REGION', 'us-east-1'),
    'VERIFY_SSL': os.environ.get('S3_VERIFY_SSL', 'true').lower() in {'1', 'true', 'yes', 'on'},
}

# Kaggle Configuration
KAGGLE_USERNAME = os.environ.get('KAGGLE_USERNAME', '')
KAGGLE_KEY = os.environ.get('KAGGLE_KEY', '')
KAGGLE_CONFIGURED = bool(KAGGLE_USERNAME and KAGGLE_KEY)
HF_TOKEN = os.environ.get('HF_TOKEN', '').strip()

GUI_IMPORT_HMAC_SECRET = os.environ.get('GUI_IMPORT_HMAC_SECRET', '')
GUI_IMPORT_URL = os.environ.get(
    'GUI_IMPORT_URL',
    'http://gui:8000/dataset/api/v1/external-imports',
)
GUI_MODEL_IMPORT_URL = os.environ.get(
    'GUI_MODEL_IMPORT_URL',
    'http://gui:8000/models/api/v1/external-imports',
)
IMPORT_QUARANTINE_BUCKET = os.environ.get('IMPORT_QUARANTINE_BUCKET', '')
IMPORT_MAX_FILES = int(os.environ.get('IMPORT_MAX_FILES', '100'))
IMPORT_MAX_BYTES = int(os.environ.get('IMPORT_MAX_BYTES', str(10 * 1024 * 1024 * 1024)))
MODEL_SYNC_MIN_FREE_BYTES = int(os.environ.get('MODEL_SYNC_MIN_FREE_BYTES', str(1024 * 1024 * 1024)))
IMPORT_MAX_REQUEST_BYTES = int(os.environ.get('IMPORT_MAX_REQUEST_BYTES', str(256 * 1024)))
PROVIDER_HTTP_TIMEOUT = int(os.environ.get('PROVIDER_HTTP_TIMEOUT', '30'))

# Log Kaggle configuration status
if KAGGLE_CONFIGURED:
    print("Kaggle credentials configured via environment variables")
else:
    print("Kaggle credentials not configured - Kaggle features will be disabled")
