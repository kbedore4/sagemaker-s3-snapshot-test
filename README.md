# sagemaker-s3-snapshot-test

Drop a CSV into S3 and a **SageMaker Pipeline** checks it, then saves it as a new **snapshot** in an
**Apache Iceberg** table. You can query the table as it is now, or as it was on any earlier load
("time travel"), from Athena.

```
 S3 landing/incoming/*.csv
        │  (EventBridge: Object Created)
        ▼
 Lambda: start pipeline ──► SageMaker Pipeline
                              ├─ 1. ValidateOrders   schema, nulls, duplicates, ranges
                              └─ 2. WriteSnapshot    one Iceberg commit = one snapshot
                                          │
                                          ▼
                     Iceberg table (S3 lake bucket + Glue Data Catalog) ──► Athena SQL
 Monitoring: failed/stopped run ─► SNS email · CloudWatch dashboard · Lambda error alarm · monthly Budget
```

## What a snapshot means here

Each daily file is a **full extract** of all orders. Each load replaces the table's contents in a
single Iceberg commit, so you get exactly **one snapshot per file**. Older versions are kept, so you can ask
"what did the orders look like on Dec 1?" Loading the same file twice is skipped.

| Load | File | Rows | Snapshot |
|---|---|---|---|
| Day 1 | `orders_2026-12-01.csv` | 40 | 1 |
| Day 2 | `orders_2026-12-02.csv` | 52 (12 new, statuses moved on) | 2 |
| Day 3 | `orders_2026-12-03.csv` | 67 | 3 |
| Broken | `bad/orders_2026-12-04_broken.csv` | rejected by validation, alert email sent | none |

## Repository layout

| Path | What it is |
|---|---|
| `job/` | Processing job (Python, PyIceberg) and its Dockerfile. Runs inside SageMaker. |
| `infra/` | AWS CDK stack (buckets, Glue, pipeline, trigger, monitoring, Athena, budget). |
| `lambda_fns/start_pipeline/` | Starts a pipeline run for each new file. |
| `sample_data/` | Three days of sample orders plus one broken file. Regenerate with `scripts/make_sample_data.py`. |
| `scripts/athena_queries.sql` | Ready-to-run queries, including time travel. |
| `bootstrap/github-oidc.yaml` | One-time template that lets GitHub deploy to AWS without stored keys. |
| `.github/workflows/` | `ci.yml` (lint, tests, synth, image build) and `deploy.yml` (deploy to dev after CI passes on `main`). |

## CI/CD

* **Every pull request and push:** ruff lint and format check, pytest (the job tests use a real local Iceberg
  table), `cdk synth`, and a Docker build of the processing image.
* **Merge to `main`:** once CI passes, `deploy.yml` signs in to AWS through GitHub OIDC, shows `cdk diff`
  and runs `cdk deploy`.
  The deploy role ARN is set in `deploy.yml`; a repository variable `AWS_DEPLOY_ROLE_ARN` overrides it.

## One-time setup: connect GitHub to AWS

You need an AWS sign-in with admin rights for these steps. Do them once, in **AWS CloudShell**
(the `>_` icon in the AWS console), with the Region set to **us-east-2**.

1. **Bootstrap CDK.** This creates the roles and the asset bucket CDK deploys through:
   ```bash
   npx -y aws-cdk@2.1148.0 bootstrap aws://$(aws sts get-caller-identity --query Account --output text)/us-east-2
   ```
2. **Create the GitHub deploy role.** Upload `bootstrap/github-oidc.yaml` with CloudShell's *Actions → Upload file*, then run:
   ```bash
   aws cloudformation deploy --region us-east-2 \
     --template-file github-oidc.yaml --stack-name github-oidc-sagemaker-s3-snapshot-test \
     --capabilities CAPABILITY_NAMED_IAM \
     --parameter-overrides GitHubOwner=<your-github-username> GitHubOwnerId=<owner-id> RepoId=<repo-id>
   aws cloudformation describe-stacks --region us-east-2 --stack-name github-oidc-sagemaker-s3-snapshot-test \
     --query "Stacks[0].Outputs[0].OutputValue" --output text
   ```
   If the account already has a GitHub OIDC provider, add `CreateOIDCProvider=false`.
   The numeric ids are in the `sub` that the Deploy job's "Show OIDC identity" step prints;
   GitHub's newer token subjects include them (`repo:OWNER@OWNERID/REPO@REPOID:ref:refs/heads/main`).
3. **Add repository variables in GitHub.** Go to *Settings → Secrets and variables → Actions → Variables*:
   * `AWS_DEPLOY_ROLE_ARN`: the ARN printed in step 2
   * `ALERT_EMAIL`: where failure alerts and budget warnings go
   * `BUDGET_USD` (optional): the monthly budget, default 20
4. Run **Actions → Deploy → Run workflow**, or push to `main`.
5. Confirm the SNS subscription email that AWS sends to `ALERT_EMAIL`.

## Try it

Each deploy copies `sample_data/` to the landing bucket under `samples/`, which does not trigger
anything. To run the pipeline, copy a file into `incoming/`, for example from AWS CloudShell:

```bash
B=<LandingBucketName>   # from the deploy job summary
aws s3 cp s3://$B/samples/orders_2026-12-01.csv s3://$B/incoming/
```

Watch the run in **SageMaker AI → Pipelines → orders-snapshot-dev**, or on the CloudWatch dashboard
**orders-snapshot-dev**. Then load days 2 and 3, one at a time and in order, and run the queries in
`scripts/athena_queries.sql` with the `orders-snapshot-dev` workgroup.

To see the alerting work, upload `sample_data/bad/orders_2026-12-04_broken.csv`. Validation fails,
the run stops before writing, and you get an email.

## Run tests locally

```bash
python3.12 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt
pytest -q
```

## Costs and clean-up

Each run uses two short `ml.t3.medium` processing jobs, which cost a few cents. S3, Glue, Lambda and
EventBridge cost next to nothing at this size, and Athena charges for the data each query scans.
The budget alert warns you at 80% of the monthly limit.

Everything is set up as a sandbox. `npx aws-cdk@2.1148.0 destroy` removes the stack, including the
buckets and their data.

## Notes and next steps

* Upload files **one at a time**. Two runs committing at the same moment would conflict, and the second
  would fail and send an alert. A queue or SageMaker's parallelism settings can serialize runs later.
* Snapshots are kept indefinitely. For long-running use, add a scheduled clean-up of old snapshots
  (Athena `VACUUM` or PyIceberg) and compaction (`OPTIMIZE`).
* To add a `prod` stage, deploy with `ENV_NAME=prod` behind a GitHub Environment with required reviewers.
