import boto3
import json

def sns_publish(sns_arn, email_sub, email_body):
        try:
            sns_client = boto3.client("sns")
            sns_status = sns_client.publish(
                TopicArn=sns_arn, Subject=email_sub, Message=email_body
            )
            return sns_status["ResponseMetadata"]["HTTPStatusCode"]
        except Exception as e:        
            raise e
        
def generate_email_body(alert_flag,current_load_timestamp,environment,failure_email_body_msg,success_email_body_msg,job_name,error_message):
        try:
            alert_flag = alert_flag.upper()
            curnt_time_msg = current_load_timestamp
            failure_email_body = failure_email_body_msg
            success_email_body = success_email_body_msg
            if alert_flag == "SUCCESS":
                email_body = success_email_body.format(
                    job_name=job_name, run_date=curnt_time_msg, environment=environment
                )
            else:
                email_body = failure_email_body.format(
                    job_name=job_name,
                    run_date=curnt_time_msg,
                    environment=environment,
                    error=error_message,
                )
    
            email_sub = f"{environment}:{alert_flag}:Glue_Job{curnt_time_msg}"
    
            return [email_sub, email_body]
    
        except Exception as e:            
            raise e
    