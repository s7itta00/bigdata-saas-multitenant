"""Reglages Django : interface locale, sans base de donnees (tout est lu dans des fichiers JSON)."""
from pathlib import Path

from django.core.management.utils import get_random_secret_key

BASE_DIR = Path(__file__).resolve().parent.parent
SECRET_KEY = get_random_secret_key()        # nouvelle cle a chaque lancement : rien de secret dans le depot
DEBUG = True                                # usage local uniquement
ALLOWED_HOSTS = ["localhost", "127.0.0.1"]

INSTALLED_APPS = ["django.contrib.staticfiles", "projet"]
MIDDLEWARE = ["django.middleware.security.SecurityMiddleware", "django.middleware.common.CommonMiddleware"]
ROOT_URLCONF = "config.urls"
TEMPLATES = [{"BACKEND": "django.template.backends.django.DjangoTemplates", "APP_DIRS": True,
              "OPTIONS": {"context_processors": ["django.template.context_processors.request"]}}]
DATABASES = {}
LANGUAGE_CODE = "fr"
USE_THOUSAND_SEPARATOR = True
TIME_ZONE = "Africa/Casablanca"
STATIC_URL = "static/"
