from databricks.sdk import WorkspaceClient
import time

ws = WorkspaceClient(
    host = "https://dbc-faf637e5-de44.cloud.databricks.com" ,
    token = os.getenv("DATABRICKS_TOKEN")
)

job_trigger = ws.jobs.run_now(job_id = 582008239077011)

while True:
    job_run = ws.jobs.get_run(job_trigger.run_id)
    if job_run.state.life_cycle_state in ["TERMINATED" , "SKIPPED" , "INTERNAL_ERROR"]:
        if job_run.state.result_state == "SUCCESS" :
            print("job completed successfully")
            break
        else:
            raise Exception(f"job failed with state : {job_run.state.result_state}")
            
    time.sleep(5)