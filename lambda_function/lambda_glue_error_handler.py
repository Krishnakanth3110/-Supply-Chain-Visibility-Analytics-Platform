import boto3
import json

sns_client = boto3.client('sns')

def lambda_handler(event, context):
    message = f"Glue job failed: {json.dumps(event)}"
    response = sns_client.publish(
        TopicArn="arn:aws:sns:us-east-2:509399637194:glue_error_handler:c5c9e437-9a7f-4529-855f-432d49ebc2d2",
        Message=message,
        Subject="AWS Glue Job Failed"
    )
    return {"status": "Notification sent", "sns_response": response}
