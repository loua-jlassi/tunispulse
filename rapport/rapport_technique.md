# Rapport technique — TunisPulse

Master AI, Centrale iT, projet Data Science S3.  
Groupe : à compléter.

## 1. Problème

Le Grand Tunis concentre des pointes de congestion, des accidents et des épisodes de pollution qui ne se voient pas dans un rapport quotidien. TunisPulse traite des flux de trafic, de météo et de qualité de l'air en continu, pour alerter en quelques secondes et estimer la congestion quinze minutes à l'avance.

Les données viennent d'un simulateur. Il n'y a pas de capteur réel ni de mise en production. Le simulateur est reproductible (graine aléatoire) et fournit la vérité terrain des scénarios injectés.

## 2. Architecture

Dix zones : Tunis Centre, Lac 1, Lac 2, Ariana, La Marsa, Carthage, Ben Arous, Radès, Mégrine, Manouba.

```
simulateur Python
    |  traffic, air_quality, weather
    v
Kafka (KRaft, un broker)
    |
    v
Spark Structured Streaming
    |-- nettoyage, déduplication, watermark
    |-- fenêtres glissantes 5 min / 1 min
    |-- jointure trafic + météo + air
    |-- scoring (règles + Isolation Forest + XGBoost)
    v
topic alerts  +  fichiers data/live et Parquet
    ^
    |
dashboard Streamlit  --topic control-->  simulateur
```

Le dashboard lit les fichiers produits par le simulateur et par Spark, et renvoie les ordres de scénario sur le topic `control`. Kafka reste le bus entre les processus.

Deux façons de lancer la même chose :

- `bash scripts/run_local.sh` sur cette machine (Kafka téléchargé dans `.tools/`, pas de Docker) ;
- `docker compose up --build` quand Docker est disponible. Les conteneurs utilisent le listener interne `kafka:19092`.

## 3. Simulateur

Chaque zone a une capacité, une vitesse libre et un profil (affaires, résidentiel, côtier, industriel, événement). La charge de base dépend de l'heure et du jour. Un bruit gaussien est ajouté, puis les scénarios modifient l'état :

| Scénario | Effet |
|---|---|
| Heure de pointe | Charge forcée au niveau du pic, y compris hors horaire de bureau |
| Accident | Vitesse × 0,30 |
| Pluie forte | Vitesse × 0,70, pluie à 9 mm, toutes les zones |
| Pic de pollution | PM2.5 + 95 µg/m³ |
| Panne capteur | Valeurs nulles, figées ou aberrantes |
| Événement local | Véhicules × 2,05 (démo prévue à Radès) |

Le flux Kafka contient environ 2 % de doublons, 1 % de messages en retard et 1 % de champs manquants. Le journal `data/incidents.jsonl` enregistre chaque scénario déclenché. Un mode Ramadan existe dans le générateur (`ramadan=True`) : les pics se déplacent vers 17 h et 22 h. Il n'est pas actif par défaut.

## 4. Spark

`spark_jobs/streaming_job.py` ouvre plusieurs requêtes, chacune avec sa propre lecture Kafka (Spark n'autorise qu'un sink par flux) :

1. Micro-lots de 5 secondes sur le trafic brut. C'est le chemin qui alimente la carte, les alertes et la prévision. Un message nul isolé (le 1 % d'imperfection) ne déclenche pas une panne : il faut une majorité de valeurs absentes dans le lot, ou une absence qui dure.
2. Dernières mesures météo et air, gardées en mémoire sur le driver pour compléter le lot trafic.
3. Agrégat en fenêtre glissante de 5 minutes, pas de 1 minute, mode `update`, écrit dans `data/live/windows_latest.json`.
4. Jointure interne des trois agrégats sur la fenêtre et la zone, avec watermark de 90 secondes, écrite en Parquet (`data/agg/joined`). Cette sortie est différée le temps que la fenêtre se ferme. C'est voulu : le watermark sert à ne pas joindre indéfiniment des messages en retard.

Le nettoyage reprend les seuils de `common/cleaning.py` : vitesse hors de [0, 160], véhicules hors de [0, 3000], PM négatif ou trop haut, doublons d'`event_id`.

## 5. Modèles

Entraînement : `python ml/train.py`. Quatorze jours simulés, pas d'une minute, graine 42. Découpage **temporel** 80 / 20. Aucun mélange aléatoire des lignes. Le profil horaire utilisé comme variable est calculé uniquement sur la partie apprentissage.

### Prévision de congestion à +15 min

XGBoost (180 arbres, profondeur 5). La cible est l'indice de congestion quinze minutes plus tard. La baseline « dernière valeur » répète la congestion courante.

| | MAE | RMSE |
|---|---|---|
| XGBoost | 0,0131 | 0,0268 |
| Baseline dernière valeur | 0,0229 | 0,0432 |

Le modèle est retenu : il bat la baseline sur les deux métriques (160 580 lignes d'apprentissage, 40 020 de test).

La variable dominante est `profile_ahead` : la congestion habituelle de la zone, au créneau de 10 minutes qui correspond à t+15, estimée sur l'historique d'apprentissage. Viennent ensuite le profil actuel, la congestion courante et le retard d'une minute. C'est le comportement attendu : à l'échelle de 15 minutes, l'heure de la journée dit plus que le seul dernier point, surtout au début d'une pointe.

### Anomalies

Le détecteur en ligne est un z-score glissant sur 20 minutes, complété par des règles :

- accident si la vitesse tombe sous la moitié de sa moyenne récente et que la pluie n'explique pas la baisse (la pluie ne retire qu'environ 30 %) ;
- pollution si PM2.5 ≥ 75 µg/m³ ;
- panne si les valeurs sont absentes, figées ou aberrantes ;
- événement local si le nombre de véhicules dépasse 1,65 fois sa moyenne récente.

Isolation Forest (200 arbres, contamination 2 %) est entraîné sur les minutes sans incident et chargé au démarrage de Spark. Son score ne produit une alerte générique que s'il est extrême **et** que la vitesse baisse déjà. Les alertes notées dans le rapport sont celles du détecteur à règles, qui est celui branché sur le flux.

Sur les 20 % les plus récents de l'historique (15 incidents : 6 accidents, 3 pollutions, 3 pannes, 3 événements) :

| Précision | Rappel | F1 | Délai médian |
|---|---|---|---|
| 1,00 | 1,00 | 1,00 | 0 min |

72 alertes, toutes rattachées à un incident. Ce score est celui du simulateur : les chocs injectés sont francs (vitesse divisée par trois, PM2.5 qui bondit). Sur de vrais capteurs, le même seuil produirait des faux positifs et le F1 baisserait. Le test `tests/test_model.py` refait un apprentissage court et vérifie que la prévision bat la baseline et que le F1 reste au moins à 0,6.

## 6. Dashboard

Streamlit, carte pydeck (fond Carto, sans clé Mapbox), courbes Plotly, liste d'alertes, filtres par zone et par type. Le panneau latéral publie sur `control`. Le halo autour d'une zone est la prévision à +15 min ; le disque central est la congestion instantanée. Une zone grise a un capteur muet.

Le texte « résumé de la situation » est une phrase construite à partir des agrégats affichés. Ce n'est pas un appel à un LLM : le cahier des charges le marque en priorité basse, et aucun service externe n'est requis pour la démo.

## 7. Tests

```bash
.venv/bin/python -m pytest -q
python scripts/load_test.py 2000
```

Les tests couvrent les profils horaires, les effets des scénarios, le rejet des valeurs aberrantes, la déduplication, les règles d'alerte (accident, pluie qui ne doit pas être prise pour un accident, pollution, panne) et la comparaison à la baseline.

## 8. Limites

- Un seul broker, pas de haute disponibilité.
- La jointure watermarkée n'émet pas pendant les premières minutes : le dashboard s'appuie sur le micro-lot de 5 secondes pour rester réactif.
- Le F1 des anomalies est optimiste parce que les scénarios sont artificiellement nets.
- Pas de source réelle (API ou capteur). Le simulateur est isolé dans `common/generator.py` pour pouvoir être remplacé plus tard.
- Docker Compose est fourni et n'a pas été exécuté ici : Docker Desktop n'est pas installé. Le mode local a été le chemin vérifié.

## 9. Ce qu'il faut savoir expliquer

- Pourquoi le découpage du modèle est temporel.
- Pourquoi `profile_ahead` domine l'importance des variables.
- La différence entre le chemin rapide (5 s) et la fenêtre de 5 minutes.
- Pourquoi un ralentissement sous la pluie n'est pas classé accident (ratio 0,70 contre 0,30).
- Où sont produits les topics, et qui consomme `control`.
