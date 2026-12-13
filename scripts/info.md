1.create s3 buckets
yt-data-pipeline-bronze-haoj
yt-data-pipeline-silver-haoj
yt-data-pipeline-gold-haoj
yt-data-pipeline-script-haoj

2.upload files via cli
install aws cli:  irm https://awscli.amazonaws.com/v2/install.ps1 | iex
aws configure

3.setup needed roles and permissions
arn:aws:sns:ap-southeast-5:155908724326:yt-data-pipeline-alerts

SNS arn: arn:aws:sns:ap-southeast-5:155908724326:yt-data-pipeline-alerts:0e6fc5a7-ba95-4446-aad5-5ab6b806258a

--bronze_database yt-pipeline-bronze-dev
--bronze_table raw_statistics
--silver_bucket yt-data-pipeline-silver-haoj
--silver_database yt-pipeline-silver-dev
--silver_table clean_statistics