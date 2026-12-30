from django.urls import path

from projet import views

urlpatterns = [
    path("", views.tableau, name="tableau"),
    path("api/gold/", views.api_gold, name="api_gold"),
    path("cluster/", views.cluster, name="cluster"),
]
