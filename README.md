# Ecommerce DataOps — Pipeline Olist

Pipeline de données en architecture **médaillon** (Bronze → Silver → Gold) sur le dataset
public brésilien **Olist**, avec qualité, monitoring, tests et CI.

**📊 Synthèse visuelle du projet :** [avotrajoda.github.io/DATAOps-Architecture-Medaillon-ecommerce](https://avotrajoda.github.io/DATAOps-Architecture-Medaillon-ecommerce/)

## Architecture

```text
data/raw/*.csv  →  Bronze (Parquet brut + métadonnées)
→  Silver (nettoyage, typage, quarantaine)
→  Gold   (modèle en étoile + features ML)
→  reports/kpis/*.csv
pipelines/     common.py, bronze.py, silver.py, gold.py, kpis.py
quality/       validation.py (contrôles qualité)
monitoring/    metrics.py (volumes, nulls, fraîcheur, taille)
tests/         tests pytest unitaires + intégration
reports/       rapports générés (qualité, monitoring, KPIs)
tools/hadoop/  winutils.exe + hadoop.dll (Windows uniquement)
```

## Prérequis

- Python 3.11+
- Java 17 (requis par Spark)
- Windows : `winutils.exe` + `hadoop.dll` dans `tools/hadoop/bin/`
  (sinon `HADOOP_HOME and hadoop.home.dir are unset`)

## Installation

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Placer les 9 CSV Olist dans `data/raw/`.

## Exécution

```powershell
python -m pipelines.bronze        # CSV → Parquet
python -m pipelines.silver        # nettoyage + typage
python -m pipelines.gold          # modèle en étoile
python -m pipelines.kpis          # 6 KPIs → reports/kpis/
python -m quality.validation      # 42 contrôles qualité
python -m monitoring.metrics      # métriques + variations
python -m pytest                  # tests
```

## Résultats (run de référence)

| Couche | Tables | Lignes |
|---|---:|---:|
| Bronze | 9 | 1 550 922 |
| Silver | 9 | 568 955 |
| Gold | 9 | 644 086 |

- Qualité : 42/42 contrôles OK, 0 échec critique
- Monitoring : 27 tables suivies, 0 clé nulle
- Tests : 15 passed
- KPIs : revenu mensuel, top catégories, délais par état, notes vs retard,
  taux d'annulation, moyens de paiement

## Qualité & Monitoring

- `reports/quality_report.json` : rapport détaillé (sévérité critical / warning) ;
  le script sort en code 1 si un contrôle critique échoue (utilisable en CI).
- `reports/monitoring_metrics.{json,csv}` : volumes, nulls, fraîcheur, variation > 5 % → WARN.

## CI

`.github/workflows/ci.yml` : installation + smoke test d'import + pytest.
Les tests d'intégration sont ignorés quand les données ne sont pas présentes.

## Synthèse

Une page HTML autonome résume le projet (architecture, volumes, qualité,
monitoring, tests, KPIs) : **[https://avotrajoda.github.io/DATAOps-Architecture-Medaillon-ecommerce/](https://avotrajoda.github.io/DATAOps-Architecture-Medaillon-ecommerce/)**

La source de la page est dans [`docs/index.html`](docs/index.html) ; GitHub Pages la publie automatiquement à chaque `push` sur `main`.

