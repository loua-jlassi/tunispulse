# TunisPulse

Plateforme de supervision du trafic et de la qualité de l'air du Grand Tunis.

Master AI — Centrale iT — Projet Data Science, S3.  
Groupe : à compléter (3 étudiants maximum).

Le flux est : **simulateur → Kafka → Spark Structured Streaming → modèles → dashboard Streamlit**.

## Lancer le projet (machine actuelle, sans Docker)

Docker Desktop n'est pas installé sur cette machine. Le mode local fait tourner le même code.

```bash
brew install libomp          # une seule fois, requis par XGBoost sur Mac
bash scripts/run_local.sh
```

Ouvrir http://localhost:8501

Le premier passage de Spark télécharge le connecteur Kafka (quelques minutes). Les modèles sont déjà dans `models/`. Pour les recalculer :

```bash
.venv/bin/python ml/train.py
.venv/bin/python -m pytest -q
```

Arrêt :

```bash
# Ctrl+C dans le terminal du dashboard, puis
bash scripts/stop_local.sh
```

Si Spark a déjà tourné et qu'un topic a été recréé, effacer les checkpoints avant de relancer :

```bash
rm -rf data/checkpoints data/agg data/live
```

## Lancer avec Docker Compose

Quand Docker est installé (8 Go de RAM recommandés) :

```bash
python ml/train.py
docker compose up --build
```

Le dashboard est sur le port 8501. Les services du compose parlent à Kafka sur `kafka:19092`. Depuis la machine hôte, le broker est sur `localhost:9092`.

## Démo de lundi

1. Lancer `bash scripts/run_local.sh` et attendre que la carte affiche les 10 zones.
2. Dans la barre latérale, zone **Lac 1**, bouton **Accident**.
3. En quelques secondes la vitesse chute, la zone passe au rouge, une alerte `accident` apparaît.
4. Montrer la courbe réel / prévision, puis les métriques du jeu de test dans la barre latérale.
5. Enchaîner avec **Panne capteur** (la zone passe au gris) ou **Pluie forte** (toutes les zones ralentissent d'environ 30 %, sans alerte accident).

Le scénario détaillé, le rapport et le support oral sont dans `rapport/`.

## Dossier

| Dossier | Rôle |
|---|---|
| `common/` | Zones, simulateur, nettoyage, features, détection |
| `simulator/main.py` | Publication Kafka et topic `control` |
| `spark_jobs/streaming_job.py` | Fenêtres, jointure, scoring |
| `ml/train.py` | Entraînement XGBoost et Isolation Forest |
| `dashboard/app.py` | Carte, KPI, alertes, pilotage |
| `models/` | Modèles et `metrics.json` |
| `tests/` | Tests unitaires, dont « le modèle bat la baseline » |

Topics Kafka : `traffic`, `air_quality`, `weather`, `alerts`, `control`.
