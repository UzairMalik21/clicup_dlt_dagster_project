# jobs.py
from dagster import define_asset_job
from pipelines.clickup_pipeline import run_clickup_pipeline
# ✅ Just assign the job to a variable
clickup_job = define_asset_job(
    name="clickup_job"
)