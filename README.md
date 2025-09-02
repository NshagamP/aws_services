The nag_glue_main_job.py implemented as a framework for the Glue psark jobs, the job will connect the JDBC DBs and pull the data from tables based on SQL queries 
which mentioned in the src sql config file,
the mail glue job will call the below module files to operate services for the secret values and cloudWatch logs, SNS email notifications to end users, and audi_details logic for the jobs.

nag_secret_key_values
nag_cloudwatch_logging
nag_sns_email_notification
nag_audit_table_script
nag_source_sql_scripts
