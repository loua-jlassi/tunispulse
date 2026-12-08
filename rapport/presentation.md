# Support oral — TunisPulse

Dix diapositives. Une idée par slide. Les chiffres viennent de `models/metrics.json` (14 jours, graine 42, test = 20 % les plus récents).

## 1. Titre

TunisPulse — trafic et air du Grand Tunis en temps réel.  
Master AI, Centrale iT. Noms du groupe.

## 2. Problème

Les pointes, les accidents et la pollution du Grand Tunis se décident en minutes. Un tableau quotidien arrive trop tard. Question : comment alerter et anticiper à partir de flux hétérogènes ?

## 3. Périmètre

Inclus : simulateur, Kafka, Spark Structured Streaming, deux modèles, dashboard.  
Exclu : capteurs réels, cluster, application mobile.  
10 zones, une machine, Python.

## 4. Architecture

Schéma : simulateur → topics `traffic`, `air_quality`, `weather` → Spark → `alerts` + Parquet → Streamlit.  
Retour : Streamlit → topic `control` → simulateur.

## 5. Simulateur

Profil horaire par type de quartier, bruit, scénarios injectables, 2 % de doublons, retards, valeurs manquantes. Graine fixe. Journal d'incidents = vérité terrain.

## 6. Spark

Nettoyage et déduplication. Fenêtre glissante 5 min / 1 min. Jointure des trois flux avec watermark. Chemin rapide à 5 s pour la démo, parce que la fenêtre longue ne se ferme pas instantanément.

## 7. Prévision

XGBoost, horizon +15 min, découpage temporel.  
MAE 0,013 contre 0,023 (dernière valeur). RMSE 0,027 contre 0,043.  
Variable principale : profil habituel de la zone à l'heure cible.

## 8. Anomalies

Z-score glissant + règles typées. Isolation Forest en appoint.  
Sur 15 incidents du jeu de test : précision 1, rappel 1, F1 1, délai médian 0 minute.  
À dire clairement : les chocs simulés sont francs, ce score baisserait sur des capteurs réels.

## 9. Démo

Accident à Lac 1, puis panne, puis pluie. Montrer la carte, l'alerte, la courbe.

## 10. Limites et suite

Un broker. Pas de source réelle. Le générateur est isolé pour être remplacé par une API plus tard. Difficulté principale : faire cohabiter une jointure watermarkée (lente à émettre) et une démo qui doit réagir en quelques secondes. Solution : deux requêtes Spark, pas un compromis sur l'une des deux.
