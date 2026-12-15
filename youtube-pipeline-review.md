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

