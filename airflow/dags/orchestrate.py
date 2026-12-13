from airflow.sdk import dag , task
from airflow.operators.bash import BashOperator
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState , RunResultState
import time
import pendulum

@dag(
        dag_id = "orchestrate",
        schedule = "0 11 * * *",
        catchup = False,
        start_date = pendulum.datetime(year = 2026 , month = 12 , day = 15 , tz = "America/Halifax")
)
def orchestrate():
    
    @task
    def ingest_cdc():
        ws = WorkspaceClient(
        host = "https://dbc-faf637e5-de44.cloud.databricks.com" ,
        token = os.getenv("DATABRICKS_TOKEN")
        )

        job_trigger = ws.jobs.run_now(job_id = 582008239077011)

        while True:
            job_run = ws.jobs.get_run(job_trigger.run_id)

            print(f"job run action : {job_run.state.life_cycle_state} , result state : {job_run.state.result_state}")

            if job_run.state.life_cycle_state in [RunLifeCycleState.TERMINATED , RunLifeCycleState.SKIPPED , RunLifeCycleState.INTERNAL_ERROR]:
                if job_run.state.result_state == RunResultState.SUCCESS:
                    print("job completed successfully")
                    break
                else:
                    raise Exception(f"job failed with state : {job_run.state.result_state}")
                    
            time.sleep(5)
        
        return "CDC Ingestion Completed"
        
    @task.bash
    def clean_target():
        return "rm -rf /opt/airflow/walmart_project/target && rm -rf /opt/airflow/walmart_project/logs"

    @task.bash
    def source_freshness():
        # manually set the working directory using the 'cd' command before runnning the dbt 
        return "cd /opt/airflow/walmart_project && dbt source freshness"
    
    silver_technical = BashOperator(
        task_id = 'silver_technical' ,
        bash_command = 'cd /opt/airflow/walmart_project && dbt run --select silver_t'
    )

    silver_technical_tests = BashOperator(
        task_id = 'silver_technical_tests' ,
        bash_command = 'cd /opt/airflow/walmart_project && dbt test --select silver_t'
    )

    silver_buisness = BashOperator(
        task_id = 'silver_buisness' ,
        bash_command = 'cd /opt/airflow/walmart_project && dbt run --select silver_b'
    )

    silver_buisness_tests = BashOperator(
        task_id = 'silver_buisness_tests' ,
        bash_command = 'cd /opt/airflow/walmart_project && dbt test --select silver_b'
    )
    
    gold_ephemeral = BashOperator(
        task_id = 'gold_ephemeral' ,
        cwd = '/opt/airflow/walmart_project' ,
        bash_command = 'dbt run --select gold/ephemeral'
    )

    gold_dimensions = BashOperator(
        task_id = 'gold_dimensions' ,
        cwd = '/opt/airflow/walmart_project' ,
        bash_command = 'dbt snapshot'
    )

    gold_facts = BashOperator(
        task_id = 'gold_facts' ,
        cwd = '/opt/airflow/walmart_project' ,
        bash_command = 'dbt run --select gold/fact'
    )

    ingest_cdc() >> clean_target() >> source_freshness() >> silver_technical >> silver_technical_tests >> silver_buisness >> silver_buisness_tests >> gold_ephemeral >> gold_dimensions >> gold_facts 

orchestrate_dag = orchestrate()

