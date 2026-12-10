# AWS IAM setup

These policies target the `crypto-data-pipeline-aws` stack in `eu-central-1`. Replace `ACCOUNT_ID` and `BUCKET_NAME` in local copies named `*.local.json`, which Git ignores. Use an existing private bucket in the same AWS account and region, with Block Public Access and SSE-S3 enabled.

## Configure permissions in the AWS Console

1. Open **IAM → Roles → Create role → Custom trust policy**. Paste [cloudformation-trust.json](cloudformation-trust.json) and name the role `crypto-data-pipeline-aws-cfn`. Under **Permissions → Add permissions → Create inline policy → JSON**, paste the rendered [cloudformation-execution.json](cloudformation-execution.json). This role creates and updates the named stack resources and supports rollback.
2. On the role used by the deployment profile, add [deployer.json](deployer.json) as an inline policy. For IAM Identity Center, add it as the permission set's **Inline policy** and apply that set to the account. The profile can upload the Glue script and deploy this stack with the named CloudFormation service role. Use the reviewed template because the service role manages the pipeline's IAM resources.
3. Attach [glue-operator.json](glue-operator.json) to the role that starts and monitors the Glue job. After deployment, open **CloudFormation → Stacks → crypto-data-pipeline-aws → Outputs** and copy `AthenaReadPolicyArn`. Attach that managed policy to the analyst role under **IAM → Roles → Permissions → Add permissions → Attach policies**.
4. Keep the CSV uploader on its existing `s3:PutObject` permission for `raw/quotes/*`. Leave `GitHubRepository` blank and the schedule disabled for the smoke test.

The [deployment commands](../../README.md#deploy-to-aws) submit the template directly through the CLI. The CloudFormation console's local file upload can create a separate staging bucket. If the account uses Lake Formation governance or SCPs, check the permissions for the bucket and catalog before deploying. [CloudFormation service roles](https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/using-iam-servicerole.html) · [Console template uploads](https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/cfn-console-create-stack.html)

## Single-run cost in eu-central-1

Budget for one Glue job on a single date and one small Athena query. The two `G.1X` workers use 2 DPU total. Data Quality runs inside the job, whose timeout is five minutes. Athena has a 10 MiB scan cap per query.

| Component | Estimated cost before credits and tax |
| --- | ---: |
| Glue, one-minute billing minimum | $0.0147 |
| Glue, three minutes | $0.0440 |
| Glue, five-minute timeout | $0.0733 |
| Athena, one query at the 10 MB billing minimum | About $0.00005 |

A reasonable budget for this smoke test is **about $0.08** including a small volume of S3 requests and CloudWatch logs. Actual charges depend on runtime, queries, storage, and account allowances. [Frankfurt Glue rates](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSGlue/current/eu-central-1/index.json) · [Frankfurt Athena rates](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonAthena/current/eu-central-1/index.json) · [Athena pricing](https://aws.amazon.com/athena/pricing/)
