# Rapport d'évaluation de la qualité des données – EnergyPulse (Phase 1)

- **Fichiers évalués :** 168
- **Enregistrements évalués :** 167 932 474

## 1. Contrôle des types et conversions

| Colonne brute | Type brut | Type cible | Erreurs de format / conversion |
|---|---|---|---|
| `LCLid` | texte | `string` (`^MAC\d+$`) | 0 |
| `stdorToU` | texte | `string` (`Std` / `ToU`) | 0 |
| `DateTime` | texte | `timestamp` | 0 |
| `KWH/hh (per half hour) ` | texte (avec espaces et `'Null'`) | `double` | 0 (hors `'Null'`) |

## 2. Valeurs manquantes

| Colonne | Valeurs manquantes | Pourcentage |
|---|---|---|
| `LCLid` | 0 | 0.0% |
| `stdorToU` | 0 | 0.0% |
| `DateTime` | 0 | 0.0% |
| `KWH/hh (per half hour) ` | 5 560 | 0.003311% |

- Détail `KWH/hh` manquant : `'Null'` = 5 560  vide = 0  autre non-numérique = 0
- Taux moyen de valeurs manquantes par fichier : 0.003311% (écart-type : 0.000406%, seuil IQR : 0.0041%)
- Fichiers dépassant le seuil IQR : 12 ; dépassant moyenne + 2σ : 12

## 3. Enregistrements invalides, suspects et zéros légitimes

- **Horodatages invalides :** 0
- **Valeurs non numériques hors `'Null'` :** 0
- **Consommations négatives (`< 0`) :** 0
- **Valeurs élevées suspectes (`> 20.0 kWh`) :** 0 (0.0%)
- **Consommations nulles valides (`0.0 kWh`) :** 2 002 920 (1.1927%) — *Valid zero half-hour readings (e.g. standby/unoccupied period or low-draw interval)  NOT treated as missing or invalid.*

## 4. Contrôle des doublons

- **Doublons exacts intra-fichier :** 115 453 (0.06875%) sur 168 fichiers
- **Doublons sur la clé `(LCLid  DateTime)` :** 115 453 (0.06875%) sur 168 fichiers
- **Clés dupliquées avec valeurs de consommation conflictuelles :** 0
- **Compteurs présents dans plusieurs fichiers CSV :** 167
- **Règle de déduplication documentée :** Raw files are preserved unmodified. For distributed Spark preparation: (1) strip whitespace and cast types; (2) drop exact duplicates on all 4 columns; (3) for remaining duplicate (lcl_id, measured_at) keys, log conflicts if kwh_hh differs and retain deterministic latest/valid measurement in downstream curated layer.
