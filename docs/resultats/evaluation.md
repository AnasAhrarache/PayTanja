# Évaluation des règles (depuis le 2026-12-11)

Transactions évaluées : 30908 — transactions frauduleuses injectées : 415

| Règle | Alertes | VP | FP | FN | VN | Précision stricte | Précision large | Rappel (tx) | Rappel (épisodes) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Montant anormal | 113 | 113 | 0 | 0 | 30795 | 100.0 % | 100.0 % | 100.0 % | 100.0 % (113/113) |
| Rafale | 1961 | 21 | 1940 | 195 | 28752 | 1.1 % | 1.4 % | 9.7 % | 77.8 % (21/27) |
| Voyage impossible | 32 | 32 | 0 | 0 | 30876 | 100.0 % | 100.0 % | 100.0 % | 100.0 % (32/32) |
| Commerçant à risque | 86 | 53 | 33 | 1 | 30821 | 61.6 % | 61.6 % | 98.2 % | 98.2 % (53/54) |

Toutes règles confondues (positif = fraude_injectee) :

| | Prédit fraude | Prédit normal |
|---|---:|---:|
| **Fraude injectée** | 219 (VP) | 196 (FN) |
| **Normale** | 1964 (FP) | 28529 (VN) |

Précision 10.0 %, rappel 52.8 %.

Sensibilité de la règle rafale au seuil (calcul batch sur Silver, fenêtre glissante de 60 s) :

| Seuil (plus de N tx/min) | Tx au-dessus du seuil | Dont rafales injectées | Précision (tx) | Rappel (épisodes) |
|---:|---:|---:|---:|---:|
| 5 | 5555 | 167 | 3.0 % | 100.0 % |
| 6 | 2634 | 142 | 5.4 % | 100.0 % |
| 8 | 457 | 83 | 18.2 % | 92.6 % |
| 10 | 109 | 37 | 33.9 % | 55.6 % |
