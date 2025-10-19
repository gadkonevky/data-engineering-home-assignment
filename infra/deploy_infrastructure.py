#!/usr/bin/env python3
"""
Infrastructure deployment script for stock analysis project.
This script handles file uploads that are not managed by CloudFormation.
"""

import os
import boto3
from dotenv import load_dotenv
import logging

class InfrastructureDeployer:
    def __init__(self):
        # Load environment variables from .env file
        load_dotenv()

        self.stack_name = os.getenv('STACK_NAME')
        self.region = os.getenv('AWS_DEFAULT_REGION', 'eu-central-1')

        if not self.stack_name:
            raise ValueError("STACK_NAME not found in .env file")

        self.bucket_name = f'data-engineer-assignment-{self.stack_name.lower()}'

        # Initialize AWS clients
        self.s3_client = boto3.client(
            's3',
            region_name=self.region,
            aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
            aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY')
        )

        self.cloudformation = boto3.client(
            'cloudformation',
            region_name=self.region,
            aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
            aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY')
        )

        self.logger = self._setup_logger()

    def _setup_logger(self) -> logging.Logger:
        logging.basicConfig(level=logging.INFO)
        return logging.getLogger(__name__)

    def wait_for_stack_completion(self):
        """Wait for CloudFormation stack to be ready"""
        try:
            self.logger.info(f"Waiting for stack {self.stack_name} to be ready...")

            # Check if stack exists and is in a complete state
            waiter = self.cloudformation.get_waiter('stack_create_complete')
            try:
                waiter.wait(StackName=self.stack_name)
                self.logger.info("Stack creation completed")
            except Exception:
                # If create waiter fails, try update waiter
                waiter = self.cloudformation.get_waiter('stack_update_complete')
                waiter.wait(StackName=self.stack_name)
                self.logger.info("Stack update completed")

        except Exception as e:
            self.logger.error(f"Error waiting for stack: {str(e)}")
            raise

    def upload_glue_script(self):
        """Upload the Glue job script to S3"""
        local_file = "scripts/stock_analyzer_job.py"
        s3_key = "scripts/stock_analyzer_job.py"

        try:
            if os.path.exists(local_file):
                self.logger.info(f"Uploading {local_file} to s3://{self.bucket_name}/{s3_key}")
                self.s3_client.upload_file(local_file, self.bucket_name, s3_key)
                self.logger.info("Glue script uploaded successfully")
            else:
                self.logger.error(f"Glue script {local_file} not found")
                raise FileNotFoundError(f"Glue script {local_file} not found")

        except Exception as e:
            self.logger.error(f"Error uploading Glue script: {str(e)}")
            raise

    def upload_stock_data(self):
        """Upload the stock data CSV file to S3"""
        local_file = "stocks_data.csv"
        s3_key = "input/stocks_data.csv"

        try:
            if os.path.exists(local_file):
                self.logger.info(f"Uploading {local_file} to s3://{self.bucket_name}/{s3_key}")
                self.s3_client.upload_file(local_file, self.bucket_name, s3_key)
                self.logger.info("Stock data uploaded successfully")
            else:
                self.logger.error(f"Stock data file {local_file} not found")
                raise FileNotFoundError(f"Stock data file {local_file} not found")

        except Exception as e:
            self.logger.error(f"Error uploading stock data: {str(e)}")
            raise

    def get_stack_outputs(self):
        """Get CloudFormation stack outputs"""
        try:
            response = self.cloudformation.describe_stacks(StackName=self.stack_name)
            stack = response['Stacks'][0]

            outputs = {}
            if 'Outputs' in stack:
                for output in stack['Outputs']:
                    outputs[output['OutputKey']] = output['OutputValue']

            return outputs

        except Exception as e:
            self.logger.error(f"Error getting stack outputs: {str(e)}")
            raise

    def deploy_post_cloudformation_resources(self):
        """Deploy resources that need to be created after CloudFormation stack"""
        self.logger.info("=== Post-CloudFormation Deployment ===")

        # Wait for stack to be ready
        self.wait_for_stack_completion()

        # Upload files to S3
        self.upload_glue_script()
        self.upload_stock_data()

        # Get stack outputs
        outputs = self.get_stack_outputs()

        self.logger.info("=== Deployment Summary ===")
        for key, value in outputs.items():
            self.logger.info(f"{key}: {value}")

        self.logger.info(f"S3 Bucket: {self.bucket_name}")
        self.logger.info("Files uploaded successfully!")

        self.logger.info("=== Next Steps ===")
        self.logger.info(f"1. Go to AWS Glue Console")
        self.logger.info(f"2. Find job: {outputs.get('GlueJobName', 'N/A')}")
        self.logger.info(f"3. Run the job to process the data")
        self.logger.info(f"4. Query results in Athena using database: {outputs.get('GlueDatabaseName', 'N/A')}")

def main():
    """Main deployment function"""
    print("=== Infrastructure Post-Deployment Script ===")

    try:
        deployer = InfrastructureDeployer()
        deployer.deploy_post_cloudformation_resources()

    except Exception as e:
        print(f"Deployment failed: {str(e)}")
        print("\nMake sure:")
        print("1. Your .env file is configured correctly")
        print("2. CloudFormation stack has been deployed using create-update-stack.sh")
        print("3. AWS credentials are valid")
        exit(1)

if __name__ == "__main__":
    main()