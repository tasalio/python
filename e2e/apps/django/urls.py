import os
import urllib.request

from django.contrib.auth import login
from django.contrib.auth.models import User
from django.db import connection
from django.http import HttpResponse
from django.urls import path

import tasalio


def user(request, pk):
    with connection.cursor() as cursor:
        cursor.execute("SELECT 1 WHERE 'a' = 'a'")
    urllib.request.urlopen(os.environ["MOCK"] + "/__requests").read()
    tasalio.track("django viewed user", {"pk": pk})
    tasalio.logger.info("django loaded user", {"pk": pk})
    return HttpResponse("ok")


def boom(request):
    raise ValueError("django boom")


def sign_in(request):
    account, _ = User.objects.get_or_create(username="e2e")
    login(request, account)
    tasalio.capture_message("django after login")
    return HttpResponse("in")


urlpatterns = [path("users/<int:pk>/", user), path("boom/", boom), path("login/", sign_in)]
