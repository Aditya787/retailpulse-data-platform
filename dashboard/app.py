
import json
from pathlib import Path

import pandas as pd
import streamlit as st


# =========================================================
# CONFIGURATION
# =========================================================

BASE_DIR = Path(__file__).resolve().parents[1]

DATA_DIR = BASE_DIR / "data"
LOG_DIR = BASE_DIR / "logs"

REGISTRY_FILE = (
    LOG_DIR / "batch_registry" / "batch_status.json"
)

REPORT_DIR = LOG_DIR / "reports"
QUALITY_DIR = LOG_DIR / "quality"
LANDING_DIR = DATA_DIR / "landing"

PIPELINE_STAGES = [
    "Ingestion",
    "Source Validation",
    "Integrity Validation",
    "Quality Engine",
    "Bronze Ingestion",
    "Silver Transformations",
    "Gold Transformations",
    "Monthly Analytics",
    "Product Analytics",
    "Gold Reconciliation"
]


# =========================================================
# PAGE CONFIGURATION
# =========================================================

st.set_page_config(
    page_title="RetailPulse | Data Platform",
    page_icon="📊",
    layout="wide"
)


# =========================================================
# DATA LOADING
# =========================================================

def load_json(path):

    if not path.exists():
        return {}

    try:
        with open(path, "r", encoding="utf-8") as file:
            return json.load(file)

    except (json.JSONDecodeError, OSError):
        return {}


def load_registry():

    return load_json(REGISTRY_FILE)


def load_pipeline_reports():

    reports = {}

    if not REPORT_DIR.exists():
        return reports

    for path in REPORT_DIR.glob("*_pipeline_report.json"):

        report = load_json(path)

        batch_id = report.get("batch_id")

        if batch_id:
            reports[batch_id] = report

    return reports


def load_quality_reports():

    reports = {}

    if not QUALITY_DIR.exists():
        return reports

    for path in QUALITY_DIR.glob("*_quality_report.json"):

        report = load_json(path)

        batch_id = path.name.replace(
            "_quality_report.json", ""
        )

        if report:
            reports[batch_id] = report

    return reports


def load_manifest(batch_id):

    path = LANDING_DIR / batch_id / "manifest.json"

    return load_json(path)


def load_ingestion_audit():

    path = LOG_DIR / "ingestion" / "ingestion_audit.csv"

    if not path.exists():
        return pd.DataFrame()

    try:
        return pd.read_csv(path)

    except Exception:
        return pd.DataFrame()


# =========================================================
# HELPER FUNCTIONS
# =========================================================

def format_number(value):

    try:
        return f"{int(value):,}"

    except (ValueError, TypeError):
        return "N/A"


def get_latest_batch(batch_ids):

    if not batch_ids:
        return None

    return sorted(batch_ids)[-1]


def get_manifest_datasets(manifest):

    files = manifest.get("files", [])

    if not isinstance(files, list):
        return {}

    return {
        item.get("file_name", f"dataset_{index}"): item
        for index, item in enumerate(files)
        if isinstance(item, dict)
    }


def find_metric(data, possible_names):

    if isinstance(data, dict):

        for key, value in data.items():

            if key.lower() in possible_names:
                return value

        for value in data.values():

            result = find_metric(value, possible_names)

            if result is not None:
                return result

    elif isinstance(data, list):

        for value in data:

            result = find_metric(value, possible_names)

            if result is not None:
                return result

    return None


def get_stage_status(batch, report, stage_name):

    report_stages = report.get("stages", [])

    for stage in report_stages:

        if stage.get("stage") == stage_name:

            return {
                "status": stage.get("status", "UNKNOWN"),
                "duration": stage.get("duration_seconds", "N/A"),
                "attempts": stage.get("attempts", "N/A")
            }

    history = batch.get("stage_history", [])

    matching = [
        item for item in history
        if item.get("stage") == stage_name
    ]

    if matching:

        latest = matching[-1]

        status_map = {
            "SUCCESS": "PASS",
            "FAILED": "FAIL",
            "STARTED": "RUNNING"
        }

        return {
            "status": status_map.get(
                latest.get("status"),
                latest.get("status")
            ),
            "duration": "N/A",
            "attempts": "N/A"
        }

    return {
        "status": "PENDING",
        "duration": "N/A",
        "attempts": "N/A"
    }


def is_test_batch(batch_id):

    excluded_terms = (
        "test",
        "recovery"
    )

    return any(
        term in batch_id.lower()
        for term in excluded_terms
    )


# =========================================================
# LOAD PROJECT DATA
# =========================================================

registry = load_registry()
pipeline_reports = load_pipeline_reports()
quality_reports = load_quality_reports()
ingestion_audit = load_ingestion_audit()

# Collect batch IDs from all available sources
all_batch_ids = set(registry.keys())
all_batch_ids.update(pipeline_reports.keys())
all_batch_ids.update(quality_reports.keys())

# Exclude development and recovery test batches
batch_ids = {
    batch_id
    for batch_id in all_batch_ids
    if not is_test_batch(batch_id)
}

# Apply the same filter to quality reports
quality_reports = {
    batch_id: report
    for batch_id, report in quality_reports.items()
    if batch_id in batch_ids
}

# Apply the same filter to ingestion audit
if (
    not ingestion_audit.empty
    and "batch_id" in ingestion_audit.columns
):
    ingestion_audit = ingestion_audit[
        ingestion_audit["batch_id"].isin(batch_ids)
    ]

latest_batch_id = get_latest_batch(batch_ids)


# =========================================================
# SIDEBAR
# =========================================================

st.sidebar.title("📊 RetailPulse")

st.sidebar.caption(
    "DATA ENGINEERING PLATFORM"
)

page = st.sidebar.radio(
    "Navigation",
    [
        "Overview",
        "Pipeline Monitor",
        "Batch History",
        "Data Quality",
        "Architecture"
    ]
)

st.sidebar.divider()

st.sidebar.caption(
    "RetailPulse Data Platform | Version 1.0"
)

if st.sidebar.button(
    "Refresh dashboard",
    use_container_width=True
):
    st.rerun()


# =========================================================
# HEADER
# =========================================================

st.title("RetailPulse Data Platform")

st.caption(
    "Production-style retail data engineering pipeline monitoring"
)

st.divider()


# =========================================================
# OVERVIEW
# =========================================================

if page == "Overview":

    st.subheader("Platform Overview")

    if not batch_ids:

        st.warning(
            "No pipeline batches found. Run the pipeline to populate the dashboard."
        )

    else:

        selected_batch = st.selectbox(
            "Select Batch",
            sorted(batch_ids, reverse=True),
            index=0
        )

        batch = registry.get(selected_batch, {})

        report = pipeline_reports.get(
            selected_batch, {}
        )

        quality = quality_reports.get(
            selected_batch, {}
        )

        manifest = load_manifest(selected_batch)

        datasets = get_manifest_datasets(manifest)

        status = report.get(
            "status",
            batch.get("status", "UNKNOWN")
        )

        total_records = manifest.get("total_records")

        if total_records is None:

            total_records = find_metric(
                quality,
                {
                    "total_records",
                    "total_record_count"
                }
            )

        completed = len(
            batch.get("completed_stages", [])
        )

        if report:

            completed = report.get(
                "passed_stages",
                completed
            )

        total_stages = len(PIPELINE_STAGES)

        # -------------------------------------------------
        # KPI CARDS
        # -------------------------------------------------

        col1, col2, col3, col4 = st.columns(4)

        col1.metric(
            "Pipeline Status",
            status
        )

        col2.metric(
            "Total Records",
            format_number(total_records)
        )

        col3.metric(
            "Stages Passed",
            f"{completed}/{total_stages}"
        )

        col4.metric(
            "Datasets",
            len(datasets)
        )

        st.divider()

        # -------------------------------------------------
        # BATCH INFORMATION
        # -------------------------------------------------

        st.subheader("Latest Batch Information")

        info1, info2 = st.columns(2)

        with info1:

            st.write("**Batch ID**")
            st.code(selected_batch)

            st.write("**Start Time**")

            st.write(
                report.get(
                    "start_time",
                    batch.get("start_time", "N/A")
                )
            )

            st.write("**End Time**")

            st.write(
                report.get(
                    "end_time",
                    batch.get("end_time", "N/A")
                )
            )

        with info2:

            st.write("**Current Stage**")

            st.write(
                batch.get("current_stage") or "None"
            )

            st.write("**Failed Stage**")

            st.write(
                batch.get("failed_stage") or "None"
            )

            st.write("**Duration**")

            st.write(
                f"{report.get('total_duration_seconds', 'N/A')} seconds"
            )

        st.divider()

        # -------------------------------------------------
        # DATASET SUMMARY
        # -------------------------------------------------

        st.subheader("Source Datasets")

        if datasets:

            dataset_rows = []

            for name, details in datasets.items():

                dataset_rows.append({
                    "Dataset": name,
                    "Records": details.get("record_count", "N/A"),
                    "File Size (bytes)": details.get(
                        "file_size_bytes", "N/A"
                    ),
                    "Status": details.get("status", "UNKNOWN"),
                    "Duration (seconds)": details.get(
                        "duration_seconds", "N/A"
                    )
                })

            st.dataframe(
                pd.DataFrame(dataset_rows),
                use_container_width=True,
                hide_index=True
            )

        else:

            st.info(
                "Manifest not available for this batch."
            )

        st.divider()

        # -------------------------------------------------
        # PIPELINE EXECUTION
        # -------------------------------------------------

        st.subheader("Pipeline Execution")

        stage_rows = []

        for stage_name in PIPELINE_STAGES:

            result = get_stage_status(
                batch,
                report,
                stage_name
            )

            stage_rows.append({
                "Stage": stage_name,
                "Status": result["status"],
                "Duration (seconds)": result["duration"],
                "Attempts": result["attempts"]
            })

        st.dataframe(
            pd.DataFrame(stage_rows),
            use_container_width=True,
            hide_index=True
        )

        st.divider()

        # -------------------------------------------------
        # DATA LAYERS
        # -------------------------------------------------

        st.subheader("Data Layers")

        layer1, layer2, layer3 = st.columns(3)

        layer1.info(
            "**BRONZE**\n\nRaw validated source data"
        )

        layer2.info(
            "**SILVER**\n\nCleaned and transformed data"
        )

        layer3.info(
            "**GOLD**\n\nBusiness-ready analytics"
        )


# =========================================================
# PIPELINE MONITOR
# =========================================================

elif page == "Pipeline Monitor":

    st.subheader("Pipeline Monitor")

    if not batch_ids:

        st.info("No pipeline batches available.")

    else:

        selected_batch = st.selectbox(
            "Select Batch",
            sorted(batch_ids, reverse=True),
            key="pipeline_batch"
        )

        batch = registry.get(selected_batch, {})

        report = pipeline_reports.get(
            selected_batch, {}
        )

        st.write(f"Batch: `{selected_batch}`")

        rows = []

        for index, stage_name in enumerate(
            PIPELINE_STAGES,
            start=1
        ):

            result = get_stage_status(
                batch,
                report,
                stage_name
            )

            rows.append({
                "Order": index,
                "Stage": stage_name,
                "Status": result["status"],
                "Duration": result["duration"],
                "Attempts": result["attempts"]
            })

        st.dataframe(
            pd.DataFrame(rows),
            use_container_width=True,
            hide_index=True
        )

        with st.expander(
            "Full stage execution history"
        ):

            st.json(
                batch.get("stage_history", [])
            )


# =========================================================
# BATCH HISTORY
# =========================================================

elif page == "Batch History":

    st.subheader("Batch Execution History")

    if not batch_ids:

        st.info("No batch history found.")

    else:

        rows = []

        for batch_id in sorted(
            batch_ids,
            reverse=True
        ):

            batch = registry.get(batch_id, {})

            report = pipeline_reports.get(
                batch_id, {}
            )

            rows.append({
                "Batch ID": batch_id,

                "Status": report.get(
                    "status",
                    batch.get("status", "UNKNOWN")
                ),

                "Completed Stages": len(
                    batch.get("completed_stages", [])
                ),

                "Failed Stage": (
                    batch.get("failed_stage") or "-"
                ),

                "Duration (seconds)": report.get(
                    "total_duration_seconds",
                    "N/A"
                ),

                "Start Time": report.get(
                    "start_time",
                    batch.get("start_time", "N/A")
                )
            })

        history_df = pd.DataFrame(rows)

        st.dataframe(
            history_df,
            use_container_width=True,
            hide_index=True
        )

        st.metric(
            "Total Recorded Batches",
            len(batch_ids)
        )


# =========================================================
# DATA QUALITY
# =========================================================

elif page == "Data Quality":

    st.subheader("Data Quality Monitoring")

    if not quality_reports:

        st.warning(
            "No quality reports found."
        )

    else:

        selected_batch = st.selectbox(
            "Select Quality Report",
            sorted(
                quality_reports.keys(),
                reverse=True
            ),
            key="quality_batch"
        )

        quality = quality_reports[selected_batch]

        total = find_metric(
            quality,
            {
                "total_records",
                "total_record_count"
            }
        )

        valid = find_metric(
            quality,
            {
                "valid_records",
                "valid_record_count"
            }
        )

        rejected = find_metric(
            quality,
            {
                "rejected_records",
                "rejected_record_count"
            }
        )

        quality_percentage = find_metric(
            quality,
            {
                "quality_percentage",
                "quality_score"
            }
        )

        c1, c2, c3, c4 = st.columns(4)

        c1.metric(
            "Total Records",
            format_number(total)
        )

        c2.metric(
            "Valid Records",
            format_number(valid)
        )

        c3.metric(
            "Rejected Records",
            format_number(rejected)
        )

        c4.metric(
            "Quality Score",
            (
                f"{quality_percentage}%"
                if quality_percentage is not None
                else "N/A"
            )
        )

        st.divider()

        st.subheader("Quality Report Details")

        st.json(quality)

        st.subheader("Ingestion Audit")

        if not ingestion_audit.empty:

            batch_audit = ingestion_audit[
                ingestion_audit["batch_id"] == selected_batch
            ]

            if not batch_audit.empty:

                st.dataframe(
                    batch_audit,
                    use_container_width=True,
                    hide_index=True
                )

            else:

                st.info(
                    "No ingestion audit rows for this batch."
                )

        else:

            st.info(
                "Ingestion audit CSV not found."
            )


# =========================================================
# ARCHITECTURE
# =========================================================

elif page == "Architecture":

    st.subheader("RetailPulse Architecture")

    st.markdown("### Data Flow")

    st.graphviz_chart(
        """
        digraph RetailPulse {

            rankdir=TB;

            node [
                shape=box,
                style="rounded,filled",
                fontname="Arial",
                color="#64748b"
            ];

            Source [
                label="Source Data\\nCSV Datasets",
                fillcolor="#dbeafe"
            ];

            Landing [
                label="Landing Zone\\nBatch Files",
                fillcolor="#dbeafe"
            ];

            Validation [
                label="Validation & Quality\\nIntegrity + Quarantine",
                fillcolor="#fef3c7"
            ];

            Bronze [
                label="Bronze Layer\\nParquet",
                fillcolor="#ffedd5"
            ];

            Silver [
                label="Silver Layer\\nTransformations",
                fillcolor="#dcfce7"
            ];

            Gold [
                label="Gold Layer\\nFact & Analytics",
                fillcolor="#ede9fe"
            ];

            Reports [
                label="Monitoring & Reports\\nBatch Registry",
                fillcolor="#f1f5f9"
            ];

            Source -> Landing;
            Landing -> Validation;
            Validation -> Bronze;
            Bronze -> Silver;
            Silver -> Gold;
            Gold -> Reports;
        }
        """,
        use_container_width=True
    )

    st.divider()

    st.subheader("Technology Stack")

    technologies = {
        "Programming": [
            "Python"
        ],

        "Distributed Processing": [
            "Apache Spark",
            "PySpark"
        ],

        "Storage": [
            "CSV",
            "Parquet"
        ],

        "Data Architecture": [
            "Landing",
            "Bronze",
            "Silver",
            "Gold"
        ],

        "Data Quality": [
            "Schema Validation",
            "Integrity Validation",
            "Quarantine",
            "Reconciliation"
        ],

        "Orchestration": [
            "Python Subprocess",
            "Retries",
            "Timeout Handling"
        ],

        "Monitoring": [
            "Python Logging",
            "JSON Reports",
            "Batch Registry",
            "Streamlit"
        ]
    }

    for category, tools in technologies.items():

        st.write(f"**{category}**")

        st.write(" · ".join(tools))

        st.write("")


# =========================================================
# FOOTER
# =========================================================

st.divider()

st.caption(
    "RetailPulse Data Platform | Built with Python, PySpark and Streamlit"
)
