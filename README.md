The nag_glue_main_job.py implemented as a framework for the Glue psark jobs, the job will connect the JDBC DBs and pull the data from tables based on SQL queries 
which mentioned in the src sql config file,
the mail glue job will call the below module files to operate services for the secret values and cloudWatch logs, SNS email notifications to end users, and audi_details logic for the jobs.

1) nag_secret_key_values
2) nag_cloudwatch_logging
3) nag_sns_email_notification
4) nag_audit_table_script
5) nag_source_sql_scripts
