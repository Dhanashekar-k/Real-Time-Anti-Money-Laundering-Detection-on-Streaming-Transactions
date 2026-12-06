# Demos

Short videos and screenshots of the system running. Each one says what it shows and how to reproduce it.

<!-- HOW TO ADD A VIDEO
     GitHub renders a video inline only if it is uploaded through github.com: open this file in the web
     editor, drag the file onto the placeholder line, and keep the https://github.com/user-attachments/assets/<id>
     line it inserts. Limit on a free plan: 10 MB per video; .mp4, .mov or .webm; H.264 plays everywhere.
     Anything longer (the main walkthrough): upload to YouTube as unlisted and link a thumbnail:
     [![Title](media/<thumb>.png)](https://youtu.be/<id>)
     Keep thumbnails and screenshots in docs/media/. -->

| # | Video | What it shows | Reproduce |
|---|---|---|---|
| 1 | Main walkthrough (script: [`video_script.md`](video_script.md)) | the problem, the architecture, a transaction from bank to alert to analyst decision, the results and the limits | the shots below |
| 2 | The whole system on EKS | nodes and pods, the Flink job running, Grafana during a replay, a case with a Claude draft, `cloud-report` PASS, the throughput step | [`deploy_aws.md`](deploy_aws.md#4-eks-the-whole-system) |
| 3 | `make demo` | a fresh clone to a working review UI on one laptop, sped up | [`setup_local.md`](setup_local.md#3-one-command-make-demo) |
| 4 | Analyst review | the queue, a case's graph and evidence, clicking a cited transaction in the draft, deciding, the audit trail | `make demo`, then the UI |
| 5 | Fault injection | a run killing pipeline processes, then the reconciliation with 0 lost and 0 extra | `make up-all`, `make flink-build`, `make golden-run`, then `make chaos RUNS=1` (no `make apps`) |

## 1. Main walkthrough

<!-- VIDEO 1 PLACEHOLDER (YouTube thumbnail link) -->

## 2. The whole system on EKS

<!-- VIDEO 2 PLACEHOLDER (≤10 MB clip) -->

## 3. `make demo`

<!-- VIDEO 3 PLACEHOLDER (≤10 MB clip or GIF) -->

## 4. Analyst review with a Claude draft

<!-- VIDEO 4 PLACEHOLDER (≤10 MB clip) -->

## 5. Fault injection and reconciliation

<!-- VIDEO 5 PLACEHOLDER (≤10 MB clip) -->

## AWS console screenshots

To be taken before `make cloud-glue-down` ([`deploy_aws.md`](deploy_aws.md#7-console-screenshots-before-teardown)): the Athena row counts of `aml_hi_large.raw_transactions` and `aml_hi_large.features_tx` (workgroup `stream-aml`, 179,702,229 each, [`glue_bucket_check.json`](../results/M14/glue_bucket_check.json)), the Glue job run history, the SageMaker training and scoring job history, and the S3 bucket.

<!-- SCREENSHOT PLACEHOLDERS
![Athena: HI-Large row counts](media/athena_counts.png)
![Glue: features job history](media/glue_job_history.png)
![SageMaker: training and scoring jobs](media/sagemaker_jobs.png)
![S3: the Iceberg warehouse](media/s3_warehouse.png)
-->

## Dashboards

<!-- SCREENSHOT PLACEHOLDERS
![Grafana Pipeline dashboard on EKS](media/grafana_pipeline_eks.png)
![Flink UI on EKS](media/flink_ui_eks.png)
-->
