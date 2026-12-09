# Inspection du jeu de données de consommation (*Low Carbon London*)

- **Fichiers CSV sur disque :** 168
- **Fichiers inspectés :** 168 (scan complet : Oui)
- **Taille totale inspectée :** 7.96 GB (8542826421 octets)
- **Nombre total de lignes de données :** 167 932 474
- **En-têtes répétés entre fichiers :** 168 (1 ligne d'en-tête par fichier)
- **En-têtes répétés à l'intérieur des fichiers :** 0
- **Nombre de compteurs distincts (`LCLid`) :** 5 566
- **Compteurs partagés entre plusieurs fichiers :** 167
- **Plage temporelle :** `2011-11-23T09:00:00` → `2014-02-28T00:00:00`

## Vérification du schéma des CSV

- **En-têtes identiques sur les 168 fichiers :** Oui
- **Colonnes réelles détectées (4) :** `LCLid`, `stdorToU`, `DateTime`, `KWH/hh (per half hour) `
- **Remarque importante :** Contrairement à la structure prévisionnelle du rapport (qui évoquait 6 colonnes avec `Acorn` et `Acorn_grouped`), les 168 fichiers CSV fournis contiennent exactement 4 colonnes. De plus, la colonne `KWH/hh (per half hour) ` comporte un espace final dans l'en-tête brut.

## Répartition par type de tarif (`stdorToU`)

| Catégorie | Nombre de lignes | Pourcentage |
|---|---|---|
| `Std` | 134 148 703 | 79.8825% |
| `ToU` | 33 783 771 | 20.1175% |

## Statistiques descriptives (`KWH/hh (per half hour) `)

- **Mesures numériques valides :** 167 926 914
- **Consommation totale cumulée :** 35 560 708.67 kWh
- **Moyenne :** 0.211763 kWh/demi-heure
- **Écart-type :** 0.297259 kWh/demi-heure
- **Minimum :** 0.0 kWh
- **Maximum :** 10.7609997 kWh
- **Quantiles (échantillon régulier au pas 100  1 679 325 points) :** Q25=0.058  Médiane=0.117  Q75=0.239  P95=0.7468  P99=1.49
- **Mesures à zéro valide (`0.0 kWh`) :** 2 002 920 (1.1927%)
