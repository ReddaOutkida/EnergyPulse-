# Inspection du fichier complémentaire `Tariffs.xlsx`

- **Fichier analysé :** `data\raw\tariffs\Tariffs.xlsx` (245384 octets)
- **Feuilles détectées :** `Sheet1`, `Sheet2`, `Sheet3`
- **Feuille principale exploitée :** `Sheet1` (17520 lignes × 2 colonnes)
- **Feuilles vides :** Sheet2, Sheet3

## Schéma et types détectés

| Colonne | Type Pandas | Valeurs manquantes | % manquant |
|---|---|---|---|
| `TariffDateTime` | `datetime64[us]` | 0 | 0.0% |
| `Tariff` | `str` | 0 | 0.0% |

## Couverture temporelle et complétude

- **Début :** `2013-01-01T00:00:00`
- **Fin :** `2013-12-31T23:30:00`
- **Horodatages distincts :** 17520
- **Doublons temporels :** 0
- **Grille 30 min complète sur 2013 (17 520 pas) :** Oui

## Catégories tarifaires (`Tariff`)

| Catégorie | Nombre d'intervalles | Pourcentage |
|---|---|---|
| `Normal` | 15072 | 86.0274% |
| `Low` | 1660 | 9.4749% |
| `High` | 788 | 4.4977% |

## Relation avec les données de consommation

- Strictly calendar year 2013 (2013-01-01 00:00:00 to 2013-12-31 23:30:00) at 30-minute granularity.
- Matches the 30-minute DateTime intervals of the Low Carbon London smart-meter readings.
- Designed for Time-of-Use (stdorToU == 'ToU') dynamic tariff trial meters; standard flat-tariff ('Std') meters are not governed by dynamic ToU price signals.
- Consumption data spans late 2011 to early 2014, whereas Tariffs.xlsx only covers 2013.
- Records outside 2013 cannot be directly matched to a 2013 tariff entry.
- Future Spark enrichment should perform a left join on 2013 timestamps and restrict tariff-impact analyses to 2013 (and distinguish Std vs ToU meters).
