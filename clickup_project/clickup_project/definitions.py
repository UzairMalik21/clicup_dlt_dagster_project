from dagster import Definitions
from asset import clickup_asset
from jobs import clickup_job

defs = Definitions(
    assets=[clickup_asset],
    jobs=[clickup_job]
)