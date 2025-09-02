failure_email_body = """
    Project Name  :  av-edm,
    Job Name  :  {job_name},
    Job RunDate  :  {run_date},
    Job Status  :  Failure ,
    Job Failure Reason  :  {error},
    Service  :  AWS-Glue  
"""


success_email_body = """
    Project Name  :  av-edm,
    Job Name  :  {job_name},
    Job RunDate  :  {run_date},
    Job Status  :  Success,
    Service  :  AWS-Glue
"""

LOG_FILES = {
    "log_grp"  : "av-edm/aws/glue",
    
}

def last_load_stmt(trg_schema,audit_tbl,job_name):
    return f"""Select max(start_time) as last_load_dttm from {trg_schema}.{audit_tbl}
                         where job_name ='{job_name}' and job_status = 'success' """
def insert_stmt(trg_schema,audit_tbl,job_name,load_start_timestamp,project_name,session_id):
    return f"""INSERT INTO {trg_schema}.{audit_tbl}(job_name,start_time,end_time,job_status,project,session_id)
     VALUES('{job_name}','{load_start_timestamp}','{load_start_timestamp}','running','{project_name}','{session_id}')""" 

def update_stmt(trg_schema,audit_tbl,load_end_timestamp,session_id,job_status,last_load_dttm,row_count):
    return f"""update {trg_schema}.{audit_tbl} set job_status = '{job_status}', end_time = '{load_end_timestamp}', 
             last_load_date ='{last_load_dttm}', records_processed = '{row_count}' where session_id = '{session_id}'"""                                                    

sns_arn = "arn:aws:sns:us-east-1:395527390279:av-edm-cgdcd-alarm-dev"
rpt_secret_key = "av-edm/Informatica/RDS_DEV"
one_fa_secret_key = "av-edm-1fa-db-qa-credentials"
region = "us-east-1"
project_name = "EDM"
src_schema = 'edm_raw'
trg_schema = 'edm_raw'
audit_table = 'job_audit_log'
default_date = "2099-01-01 00:00:00.000" 
asset_fa_ge_cfmdx_aircraft ={
            "delete_query" : "delete from edm_raw.asset_fa_ge_cfmdx_aircraft_rpt;",
            "trg_table"    : "asset_fa_ge_cfmdx_aircraft_rpt"                     
}
