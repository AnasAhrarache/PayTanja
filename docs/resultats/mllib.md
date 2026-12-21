# Score appris (Spark MLlib, forêt aléatoire) vs règles — depuis le 2026-12-21

Apprentissage : 67059 transactions (912 fraudes), test (30 % les plus récentes) : 28747 (404 fraudes).

AUC-PR = 0.6682, AUC-ROC = 0.9471

| Détecteur (jeu de test) | VP | FP | FN | Précision | Rappel | F1 |
|---|---:|---:|---:|---:|---:|---:|
| Règles (au moins une alerte) | 236 | 1956 | 168 | 10.8 % | 58.4 % | 0.1819 |
| Modèle, score ≥ 0.5 | 309 | 420 | 95 | 42.4 % | 76.5 % | 0.5455 |
| Modèle, score ≥ 0.7 | 260 | 131 | 144 | 66.5 % | 64.4 % | 0.6541 |
| Modèle, score ≥ 0.9 | 113 | 10 | 291 | 91.9 % | 28.0 % | 0.4288 |

Rappel par scénario (jeu de test) :

| Scénario | Fraudes | Modèle (≥ 0,5) | Règles |
|---|---:|---:|---:|
| commercant_risque | 50 | 98.0 % | 100.0 % |
| montant_anormal | 121 | 92.6 % | 100.0 % |
| rafale | 175 | 53.1 % | 9.7 % |
| voyage_impossible | 58 | 94.8 % | 82.8 % |

Importance des variables :

| Variable | Importance |
|---|---:|
| nb_20s | 0.2327 |
| commercant_surveille | 0.2042 |
| log_montant | 0.1629 |
| ratio_moyenne | 0.1352 |
| vitesse_kmh | 0.0954 |
| nb_1min | 0.0915 |
| dist_prec_km | 0.0772 |
| heure | 0.0009 |
