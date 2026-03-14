from airflow import Dataset
from airflow.decorators import dag, task
from datetime import datetime
import pandas as pd
import numpy as np
import yaml
import os

CONFIG_PATH = r"/mnt/c/Users/babir/Downloads/Projects/DataEngineering/Airflow/config/config.yaml"  # update to your path
OUTPUT_DIR = r"/mnt/c/Users/babir/Downloads/Projects/DataEngineering/Airflow/logs"  # directory to store reports
os.makedirs(OUTPUT_DIR, exist_ok=True)


config_dataset = Dataset(CONFIG_PATH)
report_dataset = Dataset(os.path.join(OUTPUT_DIR, "data_quality_report.csv"))


# ==========================================================
# Helper functions
# ==========================================================
def load_config(path):
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

def read_sheets(file_path):
    """Read all sheets from .ods/.xlsx file."""
    return pd.read_excel(file_path, sheet_name=None, engine="odf")

def on_failure(): 
    print("import data task failed!")

# ==========================================================
# DAG definition
# ==========================================================
@dag(
    dag_id="data_quality_factors",
    start_date=datetime(2025, 10, 25),
    schedule_interval=None,
    schedule=[config_dataset],
    catchup=False,
    description="Calculates different data quality factors of different sources"
)
def data_quality_dag():

    @task(on_failure_callback=on_failure,)
    
    def import_data(file_path: str):
        sheets_dict = read_sheets(file_path)
        return {name: df.to_json() for name, df in sheets_dict.items()}

    # Extract Series JSON (task instance)
    @task
    def extract_column(data_dict: dict, col_name: str, sheet_name: str):
        df = pd.read_json(data_dict[sheet_name])
        return df[col_name].to_json()



    # ======================================================
    # Quality metric tasks (same as yours)
    # ======================================================
    @task
    def calculate_conformity(data_dict: dict, series_json: str, rules: dict, col_name: str, sheet_name: str, conformity_threshold: float = 0.95):
        series = pd.read_json(series_json, typ="series")
        results = pd.DataFrame({"value": series})
        results["is_conform"] = True

        # ======================================================
        # 1️⃣ Data type check
        # ======================================================
        if rules.get("data_type", [False, None])[0]:
            expected_type = rules["data_type"][1]
            type_map = {"int": np.integer, "float": np.floating, "str": str}
            if isinstance(expected_type, list):
                expected_type = expected_type[0]
            results["type_ok"] = results["value"].apply(
                lambda x: isinstance(x, type_map.get(expected_type, object))
            )
            results["is_conform"] &= results["type_ok"]

        # ======================================================
        # 2️⃣ Pattern check (regex)
        # ======================================================
        if rules.get("pattern", [False, None])[0]:
            pattern = rules["pattern"][1]
            results["pattern_ok"] = results["value"].astype(str).str.match(pattern, na=False)
            results["is_conform"] &= results["pattern_ok"]

        # ======================================================
        # 3️⃣ Length check
        # ======================================================
        if rules.get("length", [False, None])[0]:
            expected_len = rules["length"][1]
            results["length_ok"] = results["value"].astype(str).str.len() == expected_len
            results["is_conform"] &= results["length_ok"]

        # ======================================================
        # 4️⃣ Range check
        # ======================================================
        if rules.get("range", [False, None])[0]:
            min_v, max_v = rules["range"][1]
            results["range_ok"] = results["value"].between(min_v, max_v)
            results["is_conform"] &= results["range_ok"]

        # ======================================================
        # 5️⃣ Allowed values check
        # ======================================================
        if rules.get("allowed_values", [False, None])[0]:
            allowed = set(rules["allowed_values"][1])
            results["allowed_ok"] = results["value"].isin(allowed)
            results["is_conform"] &= results["allowed_ok"]

        # ======================================================
        # 8️⃣ Outlier detection
        # ======================================================
        if rules.get("outlier", [False, None])[0]:
            method = rules["outlier"][1]  # "iqr" or "zscore"
            numeric_values = pd.to_numeric(series, errors="coerce")

            if method == "iqr":
                q1 = numeric_values.quantile(0.25)
                q3 = numeric_values.quantile(0.75)
                iqr = q3 - q1
                lower = q1 - 1.5 * iqr
                upper = q3 + 1.5 * iqr
                results["outlier_ok"] = numeric_values.between(lower, upper, inclusive="both")

            elif method == "zscore":
                mean = numeric_values.mean()
                std = numeric_values.std(ddof=0)
                z = abs((numeric_values - mean) / std)
                results["outlier_ok"] = z <= 3

            else:
                raise ValueError("Unsupported outlier method. Use 'iqr' or 'zscore'.")

            results["is_conform"] &= results["outlier_ok"].fillna(False)
        

        
        # ======================================================
        #  Referential integrity check
        # ======================================================
        if "referential" in rules and rules["referential"][0]:
            ref_info = rules["referential"][1]
            ref_sheet = ref_info["ref_sheet"]
            ref_column = ref_info["ref_column"]

            # Use data_dict (not all_sheets)
            if data_dict and ref_sheet in data_dict:
                ref_df = pd.read_json(data_dict[ref_sheet])
                ref_series = ref_df[ref_column].dropna().unique()
                results["referential_ok"] = results["value"].isin(ref_series)
            else:
                results["referential_ok"] = False

            results["is_conform"] &= results["referential_ok"]


        # ======================================================
        # 9️⃣ Compute conformity score
        # ======================================================
        conformity_score = results["is_conform"].mean()
        overall_conform = conformity_score >= conformity_threshold

        return {
            "metric": "conformity",
            "source": sheet_name,
            "column_name": col_name,
            "score_%": float(round(conformity_score * 100, 2)),  # ensure native float
            "is_conform": bool(overall_conform),                 # convert NumPy bool to Python bool
            "n_values": int(len(series)),                         # ensure int
            "n_conform": int(results["is_conform"].sum()),       # already int, safe
            "n_non_conform": int((~results["is_conform"]).sum())
        }


    @task
    def calculate_completeness(series_json: str, col_name:str, sheet_name: str):
        series = pd.read_json(series_json, typ="series")
        completeness = 1 - series.isna().mean()
        return {
            "metric": "completeness",
            "source": sheet_name,
            "column_name": col_name,
            "score_%": round(completeness * 100, 2)
        }

    @task
    def calculate_duplicates(series_json: str, col_name:str, sheet_name: str):
        series = pd.read_json(series_json, typ="series")
        duplicates = series.duplicated(keep=False).mean()
        return {
            "metric": "duplicates",
            "source": sheet_name,
            "column_name": col_name,
            "score_%": round(duplicates * 100, 2)
        }

    @task
    def calculate_granularity(series_json: str, col_name:str, sheet_name: str, rules: dict):
        series = pd.read_json(series_json, typ="series")
        granularity = 0
        if rules.get("range", [False, None])[0]:
            min_v, max_v = rules["range"][1]
            range_ok = series.between(min_v, max_v)
            granularity = range_ok.sum() / len(series)
        return {
            "metric": "granularity",
            "source": sheet_name,
            "column_name": col_name,
            "score_%": round(granularity * 100, 2)
        }

    # ======================================================
    # 3️⃣ Save results task (new)
    # ======================================================
    @task(outlets=[report_dataset])
    def save_results(results_list: list):
        """Aggregate all metric results and save to CSV/Excel."""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_path = os.path.join(OUTPUT_DIR, f"data_quality_report_{timestamp}.csv")

        df_results = pd.DataFrame(results_list)
        df_results.to_csv(output_path, index=False, encoding="utf-8")

        print(f"✅ Results saved to: {output_path}")
        return output_path

    # ======================================================
    # 4️⃣ Orchestrate tasks dynamically
    # ======================================================
    config = load_config(CONFIG_PATH)

    all_metric_tasks = []  # collect XComArg handles for the final saver

    for sheet_name, sheet_data in config["sheets"].items():
        file_path = sheet_data["source_path"]
        data_dict = import_data.override(task_id=f"import_data_{sheet_name}")(file_path)

        for col_info in sheet_data["columns"]:
            col_name = col_info["name"]
            qfactors = col_info["quality_factors"]

            series_json = extract_column.override(task_id=f"extract_{col_name}")(data_dict, col_name, sheet_name)

            # Keep a local variable for conformity rules (if present)
            conf_rules = {}
            if qfactors.get("calculate_conformity"):
                conf_rules = qfactors["calculate_conformity"].get("rules", {})

            # Create metric tasks and wire dependencies immediately
            if qfactors.get("calculate_conformity"):
                conf_task = calculate_conformity.override(task_id=f"conformity_{col_name}")(data_dict, series_json, conf_rules, col_name, sheet_name, 1)
                series_json >> conf_task
                all_metric_tasks.append(conf_task)

            if qfactors.get("calculate_completeness") is not None:
                comp_task = calculate_completeness.override(task_id=f"completeness_{col_name}")(series_json, col_name, sheet_name)
                series_json >> comp_task
                all_metric_tasks.append(comp_task)

            if qfactors.get("calculate_duplicates") is not None:
                dup_task = calculate_duplicates.override(task_id=f"duplicates_{col_name}")(series_json, col_name, sheet_name)
                series_json >> dup_task
                all_metric_tasks.append(dup_task)

            if qfactors.get("calculate_granularity") is not None:
                # pass rules that are relevant for granularity if needed
                gran_task = calculate_granularity.override(task_id=f"granularity_{col_name}")(series_json, col_name, sheet_name, conf_rules)
                series_json >> gran_task
                all_metric_tasks.append(gran_task)

    # Final saver task consumes the list of all metric tasks (XComArg list)
    save_results(all_metric_tasks)


dag_instance = data_quality_dag()
