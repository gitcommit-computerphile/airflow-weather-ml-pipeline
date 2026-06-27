"""
Custom Airflow Operator — extends BaseOperator.

Concept: operators encapsulate a single unit of work with a well-defined
interface (template_fields, execute).  This one saves any DataFrame-like
XCom payload to CSV and appends run metadata columns.
"""
import os

import pandas as pd
from airflow.models import BaseOperator


class SaveResultsOperator(BaseOperator):
    """
    Pull a list-of-dicts XCom from *source_task_id* and write it to CSV.

    template_fields means Airflow will render {{ ds }} / {{ run_id }} etc.
    in output_path and run_date before execute() is called.
    """

    template_fields = ("output_path", "run_date")

    def __init__(
        self,
        source_task_id: str,
        output_path: str,
        run_date: str = "{{ ds }}",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.source_task_id = source_task_id
        self.output_path    = output_path
        self.run_date       = run_date

    def execute(self, context: dict):
        ti   = context["ti"]
        data = ti.xcom_pull(task_ids=self.source_task_id)

        if not data:
            raise ValueError(f"No XCom data from task '{self.source_task_id}'")

        df = pd.DataFrame(data if isinstance(data, list) else [data])
        df["airflow_run_date"] = self.run_date
        df["airflow_run_id"]   = context["run_id"]

        os.makedirs(os.path.dirname(self.output_path), exist_ok=True)
        df.to_csv(self.output_path, index=False)
        self.log.info("SaveResultsOperator wrote %d rows → %s", len(df), self.output_path)
        return self.output_path