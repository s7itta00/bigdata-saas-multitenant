from django.urls import path

from projet import views

urlpatterns = [
    path("", views.accueil, name="accueil"),
    path("tenants/", views.tenants, name="tenants"),
    path("temps-reel/", views.temps_reel, name="temps_reel"),
    path("graphe/", views.graphe, name="graphe"),
    path("alertes/", views.alertes, name="alertes"),
    path("cluster/", views.cluster, name="cluster"),
]
