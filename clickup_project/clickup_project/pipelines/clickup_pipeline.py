import dlt
import requests
import os
from dotenv import load_dotenv

load_dotenv()

CLICKUP_API_TOKEN = os.getenv("CLICKUP_API_TOKEN")
CLICKUP_SPACE_ID = os.getenv("CLICKUP_SPACE_ID")
# pipelines/clickup_pipeline.py

def run_clickup_pipeline():
    print("Running ClickUp → Postgres pipeline")

@dlt.resource(
    write_disposition="merge",
    primary_key="id"
)
def get_lists(CLICKUP_API_TOKEN, CLICKUP_SPACE_ID):
    url = f"https://api.clickup.com/api/v2/space/{CLICKUP_SPACE_ID}/list"
    headers = {"Authorization": f"Bearer {CLICKUP_API_TOKEN}"}
    
    response = requests.get(url, headers=headers)
    data = response.json()
    
    # Safe access in case "lists" key is missing
    lists = data.get("lists", [])
    for lst in lists:
        yield lst

# -----------------------------
# RESOURCE 2: Tasks
# -----------------------------
@dlt.resource(
    write_disposition="merge",
    primary_key="id"
)
def get_tasks(CLICKUP_API_TOKEN, CLICKUP_SPACE_ID, created_at=dlt.sources.incremental("date_created")):
    url = f"https://api.clickup.com/api/v2/space/{CLICKUP_SPACE_ID}/task"
    headers = {"Authorization": f"Bearer {CLICKUP_API_TOKEN}"}
    
    params = {}
    if created_at.last_value:
        params["date_created_gt"] = created_at.last_value

    response = requests.get(url, headers=headers, params=params)
    data = response.json()
    
    # Safe access in case "tasks" key is missing
    tasks = data.get("tasks", [])
    
    for task in tasks:
        yield task

# -----------------------------
# CREATE PIPELINE
# -----------------------------
pipeline = dlt.pipeline(
    pipeline_name="clickup_pipeline",
    destination="postgres",
    dataset_name="dagster_clickup_data"
)

# -----------------------------
# RUN PIPELINE
# -----------------------------
# Load lists first
print("Loading lists...")
lists_load = pipeline.run(get_lists(CLICKUP_API_TOKEN, CLICKUP_SPACE_ID))
print(lists_load)

# Load tasks next
print("Loading tasks incrementally...")
tasks_load = pipeline.run(get_tasks(CLICKUP_API_TOKEN, CLICKUP_SPACE_ID))
print(tasks_load)