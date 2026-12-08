# Scénario de démonstration (5 à 7 minutes)

Préparer le poste avant d'entrer : fermer les applications lourdes, lancer le projet, vérifier que la carte est colorée.

```bash
cd ~/Desktop/kaf
bash scripts/run_local.sh
```

Attendre http://localhost:8501 et la mention « Simulateur en ligne ». Spark met une à deux minutes la première fois (téléchargement du connecteur). La carte fonctionne déjà avec le simulateur.

## 1. Le problème (30 s)

Le Grand Tunis n'a pas de vue continue trafic + air. On simule 10 zones pour avoir un flux reproductible et une vérité terrain.

## 2. L'architecture (45 s)

Montrer le schéma du README : simulateur, cinq topics Kafka, Spark, modèles, Streamlit. Dire que le bouton du dashboard écrit dans `control`, et que Spark écrit dans `alerts`.

## 3. L'état normal (30 s)

Carte, vitesse moyenne, PM2.5, courbe de congestion. La courbe en trait plein est le réel. Le pointillé est la prévision faite pour cet instant (émise 15 minutes plus tôt). Le trait qui dépasse « maintenant » est l'horizon à +15 min.

Citer les chiffres du jeu de test, affichés dans la barre latérale : MAE 0,013 contre 0,023 pour la baseline « dernière valeur ».

## 4. Scénario accident (90 s)

Zone du scénario : **Lac 1**. Durée 180 s. Bouton **Accident**.

Attendre quelques secondes. Ce qu'on doit voir :

- la vitesse de Lac 1 s'effondre ;
- le disque passe au rouge ;
- une alerte `accident`, gravité haute ou critique, avec un z-score dans le message.

Phrase utile : « le détecteur compare la vitesse au niveau des vingt dernières minutes. On n'alerte que si elle tombe sous la moitié de cette moyenne. Une pluie, qui ne retire qu'environ 30 %, ne suffit pas. »

## 5. Panne de capteur (45 s)

Même zone ou Carthage. Bouton **Panne capteur**. La zone passe au gris (plus de vitesse exploitable) et une alerte `panne_capteur` apparaît. Les valeurs nulles sont aussi écartées des agrégats Spark.

## 6. Pluie (45 s)

Bouton **Pluie forte**. Elle s'applique à toutes les zones. Les vitesses baissent, la congestion monte un peu, et il n'y a pas d'alerte accident. C'est la corrélation météo / trafic demandée dans le cahier des charges.

Bouton **Arrêter** en fin de démo.

## 7. Questions probables

- *Où est le code de la fenêtre 5 min ?* `spark_jobs/streaming_job.py`, fonction `windowed`, requête `traffic-windows`.
- *Pourquoi le modèle gagne ?* Il connaît le profil habituel de la zone à l'heure cible, pas seulement la dernière mesure.
- *Peut-on refaire les mêmes données ?* Oui, graine 42, affichée dans le panneau.
- *Docker ?* `docker compose up --build`. Non lancé sur ce poste parce que Docker Desktop est absent. Le code des images est dans les Dockerfile.

Chacun présente la partie qu'il a réellement modifiée. Le correcteur peut demander d'ouvrir un fichier au hasard.
