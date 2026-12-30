import json
import logging
import os
import pathlib

from airflow.sdk import task

logger = logging.getLogger(__name__)


@task(task_display_name="update_watermark")
def commit_watermark(pending_watermarks: dict[str, str]):
    if not pending_watermarks:
        logger.warning("No watermarks to commit.")
        return

    bronze_dir = pathlib.Path(f"{os.getenv('DATA_PATH')}/bronze")

    for table_name, max_updated_at in pending_watermarks.items():
        watermark_path = bronze_dir / table_name / "watermark.json"
        with open(watermark_path, "w", encoding="utf-8") as watermark:
            json.dump(
                {
                    "table": table_name,
                    "max_updated_at": max_updated_at,
                },
                watermark,
                indent=4,
            )
        logger.info(f"Committed watermark for {table_name}: {max_updated_at}")
