from dagster import asset
from pipelines.clickup_pipeline import run_clickup_pipeline

def run_clickup_pipeline():
    # Your ClickUp → Postgres code here
    print("Fetching data from ClickUp...")
@asset
def clickup_asset():
    return [run_clickup_pipeline()]
