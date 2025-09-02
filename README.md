
**Glue scripts for JDBC BDs**
------------------------------
The nag_glue_main_job.py implemented as a framework for the Glue psark jobs, the job will connect the JDBC DBs and pull the data from tables based on SQL queries 
which mentioned in the src sql config file,
the mail glue job will call the below module files to operate services for the secret values and cloudWatch logs, SNS email notifications to end users, and audi_details logic for the jobs.

1) nag_secret_key_values
2) nag_cloudwatch_logging
3) nag_sns_email_notification
4) nag_audit_table_script
5) nag_source_sql_scripts


**Lambda for API Gateway integration**
-------------------------------------

Below 2 lambda functions integrated with API gateway, fetch the data based on parameters, headers which mentioned in the request and send the response to end users as a json recors.

1) api-Oauth-lambda.py
2) rds-data-extract-lamda with API gateway.py

The lambda api-Oauth-lambda.py will check the token authentications and generate the IAM policy for API Gateway to invoke the Lambda to execute the rds-data-extract-lamda with API gateway.py lambda functions to fetch the data from the RDS database, if the token is valid then the api-Oauth-lambda.py with generate the allow policy, if the token is not valida the the lambda will generate the deny policy for API gateway to invoke the data extration lambda.


**Lambda for cross region**
----------------------------

The lambda Gov_redhift-lambda-unload-GC-CC.py will move the data from Gov cloud redshift tables to commerial cloud s3 by using the unload commend.
it unload the multiple tables data to s3 by parsing those tables in Event JSON
