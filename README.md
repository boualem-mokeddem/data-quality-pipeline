# 📊 Data Quality Monitoring Pipeline with Apache Airflow

> A configuration-driven data quality pipeline orchestrated with Apache Airflow, designed to evaluate multiple quality metrics across multi-source datasets.

---

## 📌 Overview

This project implements a modular and scalable **data quality monitoring pipeline** using **Apache Airflow** to automatically evaluate data quality across datasets stored in `.xlsx` / `.ods` spreadsheet files.

The pipeline reads data from multiple sheets (representing different data sources), evaluates quality metrics at the **column level**, and produces structured timestamped reports that help identify issues such as:

- Missing or null values
- Duplicate entries
- Invalid data types or formats
- Out-of-range values
- Referential integrity violations

The system is **fully configuration-driven**: quality rules and column selections are defined in a `config.yaml` file, meaning no code changes are needed to adapt the pipeline to new datasets or rules.

---

## 🏗️ Architecture

```
config.yaml (trigger)
        ↓
  import_data()          ← Loads all sheets from .ods/.xlsx file
        ↓
  extract_column()       ← Extracts target column as serialized Series
        ↓
  ┌─────────────────────────────────────┐
  │  calculate_conformity()             │  ← Rules-based validation
  │  calculate_completeness()           │  ← Null value ratio
  │  calculate_duplicates()             │  ← Duplicate detection
  │  calculate_granularity()            │  ← Range-based precision
  └─────────────────────────────────────┘
        ↓
  save_results()         ← Aggregates all results into a CSV report
```

Each column-metric pair becomes a **separate Airflow task**, enabling scalable and parallel processing across multiple sheets and columns.

---

## ✨ Features

- ✅ **Configuration-driven** — define rules, columns, and metrics in YAML
- ✅ **Multi-source support** — processes multiple sheets from a single `.ods`/`.xlsx` file
- ✅ **4 quality dimensions** — conformity, completeness, duplicates, granularity
- ✅ **8 conformity rules** — type, pattern, length, range, allowed values, uniqueness, outlier detection, referential integrity
- ✅ **Cross-table referential integrity** — validate that values in one column exist in another sheet's column
- ✅ **Dynamic task naming** — Airflow Graph view shows descriptive node names (e.g., `conformity_Code_Postal`)
- ✅ **Timestamped reports** — each run produces a uniquely named CSV output
- ✅ **Dataset-triggered DAG** — the DAG can be triggered automatically when the config file is updated (Airflow Dataset API)
- ✅ **Failure callbacks** — task-level failure handling

---

## 📐 Supported Quality Metrics

### 1. 🔍 Conformity
Validates whether column values conform to defined rules.

| Rule | Description | Example |
|------|-------------|---------|
| `data_type` | Checks if values match an expected Python type | `[True, "int"]` |
| `pattern` | Validates values against a regex pattern | `[True, "^[0-9]{5}$"]` |
| `length` | Checks the string length of each value | `[True, 5]` |
| `range` | Validates numeric values are within `[min, max]` | `[True, [0, 100000]]` |
| `allowed_values` | Checks if values belong to a predefined set | `[True, ["A", "B", "C"]]` |
| `unique` | Detects non-unique values | `[True, null]` |
| `outlier` | Detects outliers via IQR or Z-score | `[True, "iqr"]` |
| `referential` | Cross-table inclusion check | See config example below |

### 2. 📋 Completeness
Measures the proportion of non-null values.

```
Completeness = 1 - (Number of missing values / Total values)
```

### 3. 🔁 Duplicates
Detects the percentage of duplicated entries in a column.

### 4. 📏 Granularity
Measures the proportion of values that fall within a defined numeric range, helping verify data resolution and precision.

---

## 📁 Project Structure

```
Airflow/
│
├── dags/
│   └── data_quality_dag.py       ← Main Airflow DAG
│
├── config/
│   └── config.yaml               ← Quality rules and column definitions
│
├── data/
│   └── Donnees.xlsx.ods          ← Source data file (multi-sheet)
│
├── logs/
│   └── data_quality_report_YYYYMMDD_HHMMSS.csv   ← Output reports
│
└── README.md
```

---

## ⚙️ Configuration File (`config.yaml`)

All pipeline behavior is controlled by the configuration file. Only columns listed in the config are processed.

```yaml
sheets:
  Consommation_Evry:
    source_path: "/path/to/data/Donnees.xlsx.ods"
    columns:

      - name: "Code_Postal"
        quality_factors:
          calculate_conformity:
            rules:
              data_type: [True, "str"]
              length: [True, 5]
              not_null: [True, True]
          calculate_completeness: {}
          calculate_duplicates: {}
          calculate_granularity: {}

      - name: "Salaire_Moyen"
        quality_factors:
          calculate_conformity:
            rules:
              data_type: [True, "int"]
              range: [True, [0, 100000]]
              outlier: [True, "iqr"]
          calculate_completeness: {}
          calculate_duplicates: null
          calculate_granularity: {}

  CSP:
    source_path: "/path/to/data/Donnees.xlsx.ods"
    columns:

      - name: "Code_Commune"
        quality_factors:
          calculate_conformity:
            rules:
              data_type: [True, "str"]
              referential:
                - True
                - ref_sheet: "Consommation_Evry"
                  ref_column: "Code_Postal"
          calculate_completeness: {}
```

> **Key rules:**
> - Set a metric to `null` to **disable** it for that column.
> - Set it to `{}` to **enable** it with no additional parameters.
> - Add a `rules:` block under `calculate_conformity` to specify which checks to apply.

---

## 📊 Output Report

Each pipeline run generates a timestamped CSV file:

```
logs/data_quality_report_20251024_143512.csv
```

**Example output:**

| metric | source | column_name | score_% | n_values | n_conform | n_non_conform |
|--------|--------|-------------|---------|----------|-----------|---------------|
| conformity | Consommation_Evry | Code_Postal | 96.4 | 1500 | 1446 | 54 |
| completeness | Consommation_Evry | Code_Postal | 99.1 | 1500 | — | — |
| duplicates | Consommation_Evry | Code_Postal | 2.3 | 1500 | — | — |
| granularity | CSP | Salaire_Moyen | 88.0 | 800 | — | — |

---

## 🚀 Installation

### 1. Install dependencies

```bash
pip install pandas numpy pyyaml openpyxl odfpy apache-airflow
```

> If running in WSL, ensure your Python virtual environment is activated first:
> ```bash
> source ~/airflow_venv/bin/activate
> ```

### 2. Initialize Airflow

```bash
airflow db init
```

Create an admin user:

```bash
airflow users create \
  --username admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com
```

### 3. Register the DAG

Copy your DAG file to the Airflow DAGs folder:

```bash
cp dags/data_quality_dag.py ~/airflow/dags/
```

Or create a symlink (recommended for WSL/Windows setups):

```bash
ln -s /mnt/c/path/to/your/dags ~/airflow/dags
```

### 4. Start Airflow

**Terminal 1 — Scheduler:**
```bash
airflow scheduler
```

**Terminal 2 — Webserver:**
```bash
airflow webserver -p 8080
```

Or use standalone mode for local development:
```bash
airflow standalone
```

Then open: **[http://localhost:8080](http://localhost:8080)**

---

## ▶️ Running the DAG

**From the UI:**
1. Navigate to `http://localhost:8080`
2. Find the DAG: `data_quality_factors`
3. Toggle it **ON**
4. Click **▶ Trigger DAG**

**From the terminal:**
```bash
airflow dags trigger data_quality_factors
```

---

## 🖥️ Airflow Graph View

Tasks are dynamically named based on column names, making the graph fully readable:

```
import_data
    └── extract_Code_Postal
            ├── conformity_Code_Postal
            ├── completeness_Code_Postal
            └── duplicates_Code_Postal
    └── extract_Salaire_Moyen
            ├── conformity_Salaire_Moyen
            ├── completeness_Salaire_Moyen
            └── granularity_Salaire_Moyen
                        ↓
                  save_results
```

---

## 🛠️ Technologies Used

| Technology | Purpose |
|------------|---------|
| Apache Airflow | Workflow orchestration and scheduling |
| Python 3.10+ | Core pipeline logic |
| Pandas | Data manipulation and analysis |
| NumPy | Numerical operations (outlier detection) |
| PyYAML | Configuration file parsing |
| OdfPy | Reading `.ods` spreadsheet files |
| RapidFuzz *(optional)* | Fuzzy string matching for referential integrity |

---

## 🔑 Key Design Principles

**Configuration over Code**
Quality rules and column selections can be modified in `config.yaml` without touching the pipeline logic.

**Modularity**
Each quality metric is implemented as an independent, reusable Airflow task.

**Scalability**
The TaskFlow API allows Airflow to run metric tasks in parallel across columns and sheets.

**Reproducibility**
Every run produces a timestamped report, enabling quality trend tracking over time.

---

## 🔮 Future Improvements

- [ ] Fuzzy matching for referential integrity checks
- [ ] Data drift detection between pipeline runs
- [ ] Statistical anomaly detection
- [ ] Visualization dashboard (Grafana / Superset)
- [ ] Integration with data catalogs (OpenMetadata, DataHub)
- [ ] Automatic alerting via Slack or Email on quality degradation
- [ ] Support for additional file formats (CSV, Parquet, database tables)
- [ ] Per-sheet Excel report output (one tab per data source)

---

## 👤 Author

**Boualem MOKEDDEM**  
Data Science & AI Engineer  
National Polytechnic School of Algiers (ENP)

---

## 📄 License

This project is for educational and portfolio purposes.
