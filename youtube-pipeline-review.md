# YouTube Data Pipeline — Architecture Review

Inspection snapshot: 8 December 2026, using the `codex-readonly` AWS profile in `ap-southeast-5`.

All inspection commands were read-only. Lambda environment variables, secret stores, API keys, SNS subscriber endpoints, and execution payloads were not displayed. Items marked **UNVERIFIED** were blocked by the read-only role or could not be enumerated.

## Executive summary

This is a medallion-style data pipeline that turns raw YouTube data into analytics-ready datasets:

- **Bronze:** raw video statistics in CSV and category/reference data in JSON.
- **Silver:** cleaned and enriched Parquet data, partitioned by region.
- **Gold:** category, channel, and daily trending aggregates in Parquet.
- **Orchestration:** a Standard Step Functions workflow coordinates Lambda and Glue, checks data quality before promotion to Gold, retries transient failures, and publishes outcomes to SNS.

The latest observed execution `4d17890c-ac60-418a-a2e0-44d17126cbd8` reported **`SUCCEEDED`** on 8 December 2026 from 14:24:12 to 14:30:35 MYT. The Bronze US reference JSON was written at 14:24:14, the Silver US reference partition received fresh Parquet at 14:24:20, and the newest Silver statistics write was at 14:27:10. The Lambda role now allows `s3:DeleteObject` on the Silver reference prefix. The read-only profile could not confirm individual workflow states or inspect Gold objects.

## High-level architecture

[Open the icon diagram in a browser](./youtube-pipeline-architecture.svg). It embeds the [AWS Architecture Icons](https://aws.amazon.com/architecture/icons/). The editable Mermaid version is below.

```mermaid
flowchart TD
    SFN["🔀 AWS Step Functions<br/>Standard workflow"] --> ING["⚡ AWS Lambda<br/>Ingestion"]
    API["▶️ YouTube Data API"] --> ING
    ING --> BR["🪣 Amazon S3 Bronze<br/>Raw CSV and JSON"]
    BR -->|"Statistics CSV"| BS["⚙️ AWS Glue<br/>Clean statistics"]
    BR -.->|Async JSON upload event| REF["⚡ AWS Lambda<br/>Convert reference JSON"]
    SFN -.->|Direct call with trigger flag only| REF
    REF -->|"Parquet on successful write"| SI["🪣 Amazon S3 Silver<br/>Clean Parquet"]
    BS --> SI
    SI --> DQ{"✅ AWS Lambda<br/>Silver quality checks"}
    DQ -->|"Pass"| SG["⚙️ AWS Glue<br/>Aggregate analytics"]
    SG --> GO["🪣 Amazon S3 Gold<br/>Category, channel, and trends"]
    SG -.->|Workflow completion| SNS["🔔 Amazon SNS<br/>Pipeline notifications"]
    ATH["🔍 Amazon Athena<br/>Query Silver tables"] --- DQ
    CAT["🗂️ AWS Glue Data Catalog"] --- SI

    classDef control fill:#f1ebff,stroke:#8254bb,color:#23183c
    classDef compute fill:#fff1e0,stroke:#c47818,color:#402600
    classDef storage fill:#eaf6e5,stroke:#619242,color:#193d24
    classDef glue fill:#e9f1fc,stroke:#557fad,color:#1a3452
    classDef alerts fill:#fceaf2,stroke:#b94778,color:#531938
    class SFN control
    class ING,REF,DQ compute
    class BR,SI,GO storage
    class BS,SG,CAT,ATH glue
    class SNS alerts
```

## Runbook for the deployed dev pipeline

Run these commands in PowerShell from the project root. Steps 1 and 2 check the setup. Step 3 is an optional backfill. Steps 4 and 5 run the workflow and verify the outputs. Step 6 applies when publishing code changes. The inspection used `codex-readonly`. Commands that upload data, run the pipeline, or deploy code require an approved operator profile.

### 1. Configure AWS access

Install AWS CLI v2 and sign in with IAM Identity Center. The wizard asks for your organization's start URL and Identity Center region. Select account `155908724326` and the approved permission set. Use `ap-southeast-5` as the default **workload** region. Run the configure commands only when setting up each profile for the first time. `yt-pipeline-operator` is an example profile name. [AWS CLI SSO setup](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-sso.html)

~~~powershell
Set-Location D:\aws-de1
aws --version
aws configure list-profiles

$Region = 'ap-southeast-5'
$Account = '155908724326'
$ReadProfile = 'codex-readonly'
$OperatorProfile = 'yt-pipeline-operator'

# First-time setup for each profile, if it is missing
# aws configure sso --profile $ReadProfile
# aws configure sso --profile $OperatorProfile

aws sso login --profile $ReadProfile
$ReadArgs = @('--profile', $ReadProfile, '--region', $Region, '--no-cli-pager')
$OperatorArgs = @('--profile', $OperatorProfile, '--region', $Region, '--no-cli-pager')
aws sts get-caller-identity @ReadArgs --query '{Account:Account,Arn:Arn}'
~~~

**Expected output.** Account `155908724326` and an STS assumed-role ARN. AWS CLI uses the SSO session locally. Set the YouTube API key in the ingestion Lambda's `YOUTUBE_API_KEY` environment variable through your approved access to the Lambda configuration.

### 2. Set resource names and verify the setup

~~~powershell
$Bronze = 'yt-data-pipeline-bronze-haoj'
$Silver = 'yt-data-pipeline-silver-haoj'
$Gold = 'yt-data-pipeline-gold-haoj'
$ResultsBucket = 'yt-data-pipeline-haoj-glue-athena-query-results'
$BronzeDb = 'yt-pipeline-bronze-dev'
$SilverDb = 'yt-pipeline-silver-dev'
$GoldDb = 'yt-pipeline-gold-dev'
$BronzeToSilverJob = 'yt-data-pipeline-bronze-to-silver'
$SilverToGoldJob = 'yt-data-pipeline-silver-to-gold'
$MachineArn = 'arn:aws:states:ap-southeast-5:155908724326:stateMachine:yt-data-pipeline-orchestration'
$TopicArn = 'arn:aws:sns:ap-southeast-5:155908724326:yt-data-pipeline-alerts'
$LambdaRoleArn = 'arn:aws:iam::155908724326:role/yt-data-pipeline-lambda-role'
$WorkflowRoleArn = 'arn:aws:iam::155908724326:role/yt-data-pipeline-step-functions'
$IngestionArn = 'arn:aws:lambda:ap-southeast-5:155908724326:function:yt-data-pipeline-ingestion'
$ReferenceArn = 'arn:aws:lambda:ap-southeast-5:155908724326:function:yt-data-pipeline-json-to-parquet-dev'
$QualityArn = 'arn:aws:lambda:ap-southeast-5:155908724326:function:yt-data-quality'

aws s3api get-bucket-notification-configuration --bucket $Bronze @ReadArgs
aws glue get-tables --database-name $BronzeDb @ReadArgs --query 'TableList[].{Table:Name,Format:Parameters.classification}'
aws sns get-topic-attributes --topic-arn $TopicArn @ReadArgs --query 'Attributes.{Confirmed:SubscriptionsConfirmed,Pending:SubscriptionsPending}'
~~~

**Expected output.** Bronze has an object-created rule for `youtube/raw_statistics_reference_data/` ending in `.json`. Glue lists `raw_statistics` as CSV and `raw_statistics_reference_data` as JSON. SNS currently has one confirmed subscription. A new email subscriber confirms through the link SNS sends.

On a new deployment, create the S3 buckets and Glue databases first, then the IAM roles and SNS topic. Deploy the Lambdas and the two Glue Spark jobs with the names and scripts below. Add the Bronze notification after granting Bronze S3 permission to invoke the reference Lambda. Register the Bronze CSV table with partition key `region` before running the statistics job. Add the Step Functions definition last, once its Lambda, Glue, and topic references exist. The repository contains the scripts and state definition. The inspection did not verify a full provisioning template or the Glue jobs' execution role.

| Lambda | Configuration |
|---|---|
| `yt-data-pipeline-ingestion` | `S3_BUCKET_BRONZE=yt-data-pipeline-bronze-haoj`, `YOUTUBE_API_KEY`, `SNS_ALERT_TOPIC_ARN`. Set `YOUTUBE_REGIONS` if you want to override the code's region list. |
| `yt-data-pipeline-json-to-parquet-dev` | `S3_BUCKET_SILVER=yt-data-pipeline-silver-haoj`, `GLUE_DB_SILVER=yt-pipeline-silver-dev`, `GLUE_TABLE_REFERENCE=clean_reference_data`, `SNS_ALERT_TOPIC_ARN`, and a compatible AWS SDK for pandas Lambda layer. |
| `yt-data-quality` | `SNS_ALERT_TOPIC_ARN` and a compatible AWS SDK for pandas layer. Step Functions passes the Silver database and table names. |

Before testing data quality, use a profile with Athena configuration access to verify the workgroup and its results location. The local library defaults to `primary`. The expected results bucket is `$ResultsBucket`, as referenced by the Lambda role.

~~~powershell
aws sso login --profile $OperatorProfile
$operatorAccount = aws sts get-caller-identity @OperatorArgs --query Account --output text
if ($LASTEXITCODE -ne 0 -or $operatorAccount -ne $Account) { throw 'Check the AWS account and operator profile.' }

aws athena get-work-group --work-group primary @OperatorArgs --query 'WorkGroup.{Name:Name,State:State,Results:Configuration.ResultConfiguration.OutputLocation,Enforced:Configuration.EnforceWorkGroupConfiguration}'
~~~

**Expected output.** An enabled workgroup and the S3 result location used by the query. The `codex-readonly` profile lacked `athena:GetWorkGroup`, so the live configuration was not verified.

### 3. Load the seed dataset if needed

The deployed Glue Bronze statistics table expects CSV. The repository's API ingestion Lambda writes JSON under the Bronze statistics prefix, so a fresh Silver statistics timestamp does not by itself prove that API JSON was processed. For a first run or backfill, seed the CSV files and the corresponding category JSON. The following matches [the existing upload script](./scripts/aws_copy.sh) and runs the US example. Uploading the same keys again replaces those S3 objects and triggers the reference transform for the JSON.

~~~powershell
aws s3 cp .\data\USvideos.csv "s3://$Bronze/youtube/raw_statistics/region=us/" @OperatorArgs
aws s3 cp .\data\US_category_id.json "s3://$Bronze/youtube/raw_statistics_reference_data/region=us/" @OperatorArgs
~~~

**Expected output.** Two `upload:` lines. For more regions, use the file-to-prefix mapping in the upload script. On a fresh setup, run the Bronze Glue crawler or register the CSV partitions before starting the workflow. The local Bronze-to-Silver job filters statistics to `ca`, `gb`, `us`, and `fr`.

### 4. Start the workflow

Use the operator profile signed in above. Skip the seed uploads when the Bronze dataset is already in place.

~~~powershell
$RunArn = aws stepfunctions start-execution --state-machine-arn $MachineArn --input '{}' @OperatorArgs --query 'executionArn' --output text
if ($LASTEXITCODE -ne 0 -or $RunArn -notlike 'arn:aws:states:*') { throw 'Start execution failed.' }
$RunArn

aws stepfunctions list-executions --state-machine-arn $MachineArn --max-items 5 @ReadArgs --query 'executions[].{Id:name,Status:status,Start:startDate,End:stopDate}'
~~~

**Expected output.** An execution ARN followed by a row that starts as `RUNNING` and reaches a terminal status. Match the execution ID in the SNS completion email to the ARN from this step. A workflow can report `SUCCEEDED` after a failure-notification path ends normally, so check the outputs too.

### 5. Verify the data outputs

~~~powershell
aws s3 ls "s3://$Bronze/youtube/raw_statistics_reference_data/region=us/" --recursive @ReadArgs
aws s3 ls "s3://$Silver/youtube/reference_data/region=us/" @ReadArgs
aws s3 ls "s3://$Silver/youtube/statistics/region=us/" @ReadArgs

aws glue get-tables --database-name $SilverDb @ReadArgs --query 'TableList[].{Table:Name,Path:StorageDescriptor.Location}'
aws glue get-tables --database-name $GoldDb @ReadArgs --query 'TableList[].{Table:Name,Path:StorageDescriptor.Location}'
~~~

**Expected output.** Bronze reference JSON, a current US Parquet file in Silver reference, clean statistics Parquet, and catalog entries for `category_analytics`, `channel_analytics`, and `trending_analytics`. Compare the object timestamps with the run window. Catalog entries show table locations and can exist before a new run finishes.

If the operator role can list Gold objects and read workflow history, these checks show the current Gold file timestamps and the states visited.

~~~powershell
foreach ($dataset in 'category_analytics', 'channel_analytics', 'trending_analytics') {
    aws s3 ls "s3://$Gold/youtube/$dataset/region=us/" @OperatorArgs
}
aws stepfunctions get-execution-history --execution-arn $RunArn --no-include-execution-data @OperatorArgs --query 'events[].{Type:type,State:stateEnteredEventDetails.name,Time:timestamp}'
~~~

### 6. Publish a code change when needed

These commands update existing resources. The example packages the changed reference Lambda. For ingestion, use `.\lambda\youtube-api-ingestion\lambda_function.py` and `$IngestionArn`. For data quality, use `.\data_quality\dq_lambda.py` and `$QualityArn`. The package stages each entry point as `lambda_function.py` for the configured `lambda_function.lambda_handler` handler.

~~~powershell
$LambdaSource = '.\lambda\json-to-parquet\lambda_function.py'
$LambdaTarget = $ReferenceArn
$Build = Join-Path ([System.IO.Path]::GetTempPath()) ('yt-build-' + [guid]::NewGuid())
New-Item -ItemType Directory -Path $Build | Out-Null
$EntryPoint = Join-Path $Build 'lambda_function.py'
$Artifact = Join-Path $Build 'function.zip'
Copy-Item -LiteralPath $LambdaSource -Destination $EntryPoint
Compress-Archive -LiteralPath $EntryPoint -DestinationPath $Artifact
aws lambda update-function-code --function-name $LambdaTarget --zip-file "fileb://$Artifact" @OperatorArgs --query '{Name:FunctionName,Modified:LastModified,Status:LastUpdateStatus}'
~~~

Wait for the Lambda console to show `Successful` before testing. For a Glue script change, resolve the existing job's S3 script path and upload the matching local file. Only run the matching update for the job you changed.

~~~powershell
$JobName = $BronzeToSilverJob
$JobSource = '.\glue-jobs\bronze_to_silver_statistics.py'
# For Gold, use $SilverToGoldJob and .\glue-jobs\silver_to_gold_analytics.py
$ScriptUri = aws glue get-job --job-name $JobName @OperatorArgs --query 'Job.Command.ScriptLocation' --output text
if ($LASTEXITCODE -ne 0 -or $ScriptUri -notlike 's3://*') { throw 'Could not resolve the job script location.' }
aws s3 cp $JobSource $ScriptUri @OperatorArgs

# Only if the Step Functions definition changed
aws stepfunctions update-state-machine --state-machine-arn $MachineArn --definition file://step_functions/pipeline_orchestration.json @OperatorArgs --query 'updateDate'
~~~

**Expected output.** A Lambda code update status, the Glue script upload destination, or a state machine update timestamp, depending on what changed. Run steps 4 and 5 again for an end-to-end check.

## Earlier run and the two SNS messages

| Time (MYT) | Observation |
|---|---|
| 8 Dec, 12:11:11 | Step Functions started execution `e8f84a55-830f-4b35-809e-c46a9f59be2a`. |
| 8 Dec, 12:11:13 | S3 received the new US reference JSON in Bronze. Its key matches the one in the SNS failure email. |
| 8 Dec, 12:11 | The email shows the reference Lambda was denied `s3:DeleteObject` while trying to replace Parquet in Silver under `youtube/reference_data/region=us/`. The Lambda role's S3 inline policy grants get, put, and list. |
| 8 Dec, 12:13:46 | Newest write observed in Silver statistics. The US reference prefix held one Parquet object, last modified on **7 Dec at 17:51:15 MYT**. |
| 8 Dec, 12:16:47 | Step Functions recorded `SUCCEEDED`. The workflow's completion message is configured after the synchronous Gold Glue job. |

**How both messages can be true.** The confirmed S3 notification invokes the reference Lambda asynchronously when matching JSON lands. Step Functions separately invokes the same Lambda with only a `triggered_by` flag. The repository handler looks for `Records` or a top-level `s3` object, so that direct payload processes zero records under the local code. The handler also catches per-object write errors, publishes the exact failure subject shown in the email, and returns normally with `statusCode: 200` and an `errors` array. The workflow moves from the parallel step to the quality Lambda without checking that array or the processed count. The local quality handler samples the Silver tables and checks freshness against a 48-hour window, so previous-day reference data can pass. The screenshot's subject and matching Bronze object timestamp make the asynchronous S3 invocation the likely source of the error alert.

**Verification limit.** The deployed Lambda code version and actual Step Functions branch history could not be verified. Access was denied for `states:GetExecutionHistory`, Gold S3 object listing, and CloudWatch metrics listing. If the completion email has the subject `[YT Pipeline] Pipeline completed successfully`, match the execution ID in its body to the ID above. A match ties the email to the configured post-Gold `NotifySuccess` step. It still leaves the US reference refresh unverified by that message, and the Silver object timestamp shows that partition stayed stale.

The later run confirmed that the scoped Silver delete grant was in place and that the US reference partition refreshed. The Step Functions definition still has the same result handling. It can finish normally after a failure notification and checks table quality without requiring the expected reference files from the current run.

## Verified configuration

| Area | Observed configuration |
|---|---|
| Lambda | `yt-data-pipeline-ingestion` — Python 3.11, 512 MB, 300-second timeout |
| Lambda | `yt-data-pipeline-json-to-parquet-dev` — Python 3.11, 512 MB, 303-second timeout |
| Lambda | `yt-data-quality` — Python 3.11, 512 MB, 300-second timeout |
| Lambda execution role | All three functions share `yt-data-pipeline-lambda-role` |
| Step Functions | `yt-data-pipeline-orchestration`, Standard type, AWS-owned encryption key, execution logging OFF, X-Ray tracing OFF |
| Workflow behavior | Ingest; wait 10 seconds; run reference conversion and Bronze-to-Silver Glue job in parallel; run quality checks; promote to Gold only on a pass; publish success/failure to SNS |
| Resilience | Lambda and Glue tasks have retries; failure branches publish to SNS |
| Scheduling | No EventBridge rules and no EventBridge Scheduler schedules were found in `ap-southeast-5` |
| SNS | `yt-data-pipeline-alerts` had 1 confirmed subscription and 0 pending on the recheck. No topic KMS key was configured in the initial inspection. |
| S3 notification | Bronze prefix `youtube/raw_statistics_reference_data/` plus suffix `.json` invokes the JSON-to-Parquet Lambda for all object-created events |
| Glue catalog | 2 Bronze tables, 2 Silver tables, and 3 Gold tables; all are external and partitioned by `region` |
| Latest run | `4d17890c-ac60-418a-a2e0-44d17126cbd8` reported `SUCCEEDED`. Silver US reference and statistics received writes during its run window. |

### Data model by layer

| Layer | Tables and format | Purpose |
|---|---|---|
| Bronze | `raw_statistics` (CSV), `raw_statistics_reference_data` (JSON) | Preserve source-shaped statistics and category/reference data |
| Silver | `clean_statistics`, `clean_reference_data` (Parquet) | Apply types, flatten reference data, add lineage timestamps, and derive fields such as like ratio and engagement rate |
| Gold | `category_analytics`, `channel_analytics`, `trending_analytics` (Parquet) | Produce consumption-ready metrics for reporting and analysis |

## IAM review

### Lambda role

The shared Lambda role trusts `lambda.amazonaws.com`. It has:

- AWS-managed `AWSLambdaBasicExecutionRole`, enabling CloudWatch Logs writes.
- AWS-managed `AmazonAthenaFullAccess`.
- An inline policy allowing read/write/list access to the Bronze and Silver buckets and the Athena results bucket.
- Glue catalog read and write actions on `Resource: *`.
- Athena query actions on `Resource: *`.
- Publish access to the pipeline SNS topic.
- No permissions boundary.

### Step Functions role

The orchestration role trusts `states.amazonaws.com`. It has:

- AWS-managed `AWSStepFunctionsFullAccess`.
- An inline policy that invokes the pipeline Lambdas, starts and monitors Glue jobs, and publishes to the pipeline SNS topic.
- Glue job permissions scoped to `Resource: *`.
- No permissions boundary.

The inline policy now grants `s3:DeleteObject` and `s3:PutObject` on `arn:aws:s3:::yt-data-pipeline-silver-haoj/youtube/reference_data/*`. That is the prefix the reference Lambda replaces.

### Does Lambda need full Athena access?

`AmazonAthenaFullAccess` (`arn:aws:iam::aws:policy/AmazonAthenaFullAccess`) is attached to the shared role. It grants `athena:*`. In the repository, only `yt-data-quality` calls Athena. It runs `SELECT` against the two Silver tables with `ctas_approach=False` and reads the CSV query result from S3. The ingestion and reference conversion code use S3, Glue, or SNS without calling Athena. [AWS managed policy](https://docs.aws.amazon.com/aws-managed-policy/latest/reference/AmazonAthenaFullAccess.html) · [AWS SDK for pandas query API](https://aws-sdk-pandas.readthedocs.io/en/stable/stubs/awswrangler.athena.read_sql_query.html)

The narrower Athena grant should cover `athena:GetWorkGroup`, `athena:StartQueryExecution`, and `athena:GetQueryExecution` on the actual workgroup. For `primary`, the resource is `arn:aws:athena:ap-southeast-5:155908724326:workgroup/primary`. The local `awswrangler` layer reads workgroup configuration before the query and the inline policy currently lacks `GetWorkGroup`. Keep `athena:GetQueryResults` scoped there if using the result API. Preserve the Glue catalog reads and S3 access for source data and query results, including bucket-location lookups where required. Confirm the live workgroup and results settings and test the quality Lambda under the narrower grant before detaching the managed policy. [Athena IAM action scopes](https://docs.aws.amazon.com/service-authorization/latest/reference/list_athena.html)

## Material findings

1. **Failure notifications end the workflow normally.** A caught ingestion, transform, or Gold failure can still produce a `SUCCEEDED` execution status if its SNS notification succeeds.
2. **Workflow telemetry is limited.** Step Functions execution logging and X-Ray tracing were disabled in the initial inspection. CloudWatch log groups, retention, alarms, and dashboards could not be verified.
3. **The start trigger is unverified.** No EventBridge rule or Scheduler schedule appeared in the initial regional inventory.
4. **The 10-second wait has no verified dependency.** S3 object reads are strongly consistent. If the workflow waits for an asynchronous transform, it should verify that the expected output exists or wait for explicit completion.

## Unverified items

- CloudWatch log groups, retention periods, metric alarms, and dashboards — access denied.
- Detailed Lambda configuration such as logging format, dead-letter settings, VPC attachment, tags, and non-S3 event-source mappings — access denied.
- S3 versioning, default encryption, and public-access-block settings for all three data buckets — access denied.
- Gold bucket location and notification configuration — access denied.
- Presence of additional pipeline buckets — account-wide bucket listing was denied. The three data buckets and one Athena-results bucket were identified through resource references.
- SNS subscription protocol and endpoint — subscription listing was denied; endpoints were intentionally not requested for display.
- Step Functions failure causes and state-by-state execution history — access denied.
- Glue job runtime settings and Glue execution-role permissions — not inspected because the job API can return default arguments, which may contain sensitive values.

## Interview-ready explanation

> The problem was not simply collecting YouTube data; it was turning source data with different formats into a reliable, repeatable analytics dataset. Running ingestion and transformation jobs separately created ordering risk, manual effort, inconsistent outputs, and the chance that bad data would reach reports.
>
> I designed a three-layer pipeline on AWS. Lambda lands raw video statistics and reference data in a Bronze S3 layer. Step Functions then coordinates two transformation paths in parallel: Glue cleans the larger statistics dataset, while Lambda flattens the smaller JSON reference data. Both outputs are stored as region-partitioned Parquet in Silver and registered in the Glue Data Catalog. A data-quality Lambda acts as a release gate; only validated Silver data is promoted by Glue into Gold tables for category, channel, and trending analysis. The workflow includes retries and explicit failure paths, and SNS is used for operational notifications.
>
> The result is a controlled data lifecycle rather than a collection of disconnected jobs: raw data remains traceable, cleaned data has consistent types and lineage, and business aggregates are produced only after validation. The next production-hardening steps would be making failure branches terminate as failed, confirming SNS delivery, enabling workflow logging and alarms, removing the duplicate transform trigger, and tightening IAM permissions.

## Short version for an interview

> I built the pipeline to replace a manual, failure-prone chain of ingestion and transformation jobs. It uses a Bronze/Silver/Gold design on S3, Step Functions for ordering and recovery, Lambda for ingestion and lightweight processing, Glue for distributed transformations and cataloging, and a quality gate before Gold. That made the output repeatable and analytics-ready while preserving traceability back to the raw data. I also identified production gaps around alert subscriptions, observability, duplicate triggering, and least-privilege IAM.
