# Loan data quality and analytics on AWS

A Python pipeline that prepares loan data for analysis. AWS Step Functions coordinates five Glue jobs, from loading metadata to calculating approval rates and regional trends.

[Architecture diagram](./architecture_diagram.svg) · [State machine](./stateMachineDefinition.json) · [Lambda entry point](./lambda_function.py)

## Follow a dataset through the pipeline

| Step | What happens |
| --- | --- |
| 1. [Load metadata](./Glue%20Jobs/LoadMetadataJob.py) | Load the dataset definitions used by the following jobs. |
| 2. [Profile data](./Glue%20Jobs/DataProfilingJob.py) | Inspect the input data and generate profiling results. |
| 3. [Check quality](./Glue%20Jobs/DataQualityChecksJob.py) | Retrieve validation rules from RDS, run Great Expectations against the data and write results to S3. |
| 4. [Clean records](./Glue%20Jobs/DataCleaningJob.py) | Prepare records for downstream transformations. |
| 5. [Build analytical tables](./Glue%20Jobs/DataTransformationsJob.py) | Calculate approval rates, loan purpose trends and regional metrics. |

The [Step Functions definition](./stateMachineDefinition.json) shows how job failures reach the failure state. The [validation job](./Glue%20Jobs/DataQualityChecksJob.py) is the place to start if you want to see how a dataset gets its rules.

## Architecture

![Loan data pipeline with S3, Lambda, Step Functions and AWS Glue](./architecture_diagram.svg)

## Tools and responsibilities

- **S3** stores source files and validation reports.
- **Lambda** starts the workflow and handles notifications through SNS.
- **Step Functions** runs the Glue jobs in order and handles errors.
- **AWS Glue** runs the Python jobs for profiling, validation, cleaning and transformation.
- **Great Expectations** evaluates the dataset against its validation rules.
- **RDS** stores metadata and supports relational analysis.
- **Tableau** is the visualization layer in the architecture.

[More data engineering projects](https://sagardas.info/projects/)
