failure_email_body = """
    Project Name  :  nag-project,
    Job Name  :  {job_name},
    Job RunDate  :  {run_date},
    Job Status  :  Failure ,
    Job Failure Reason  :  {error},
    Service  :  AWS-Glue  
"""


success_email_body = """
    Project Name  :  nag-project,
    Job Name  :  {job_name},
    Job RunDate  :  {run_date},
    Job Status  :  Success,
    Service  :  AWS-Glue
"""

LOG_FILES = {
    "log_grp"  : "log/aws/glue",
    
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

sns_arn = "arn:aws:sns:us-east-1:xxxxxxxx:nag-sns-alarm"
src_secret_key = "src_aws_secret_key"
trg_secret_key = "trg_aws_secret_key"
region = "us-east-1"
project_name = "nag_project"
src_schema = 'src_raw'
trg_schema = 'trg_raw'
audit_table = 'job_audit_log'
default_date = "2099-01-01 00:00:00.000" 
asset_fa_ge_cfmdx_aircraft ={
            "delete_query" : "delete from trg_raw.trg_table_name;",
            "trg_table"    : "trg_table_name"                     
}

