# Mini-Project 2: Cloud Service Log Analytics

## Workflow

The project follows this workflow:

Amazon S3 object storage -> Hadoop Streaming MapReduce baseline analytics -> Ray degraded-service detection -> comparison and validation.

## Environment

- Cloud platform: AWS
- Object storage: Amazon S3
- Compute environment: AWS EC2 Ubuntu instance
- MapReduce environment: Hadoop Streaming local mode
- Hadoop version: 3.4.1
- Ray environment: Ray local mode on EC2

## Dataset

Input dataset:

```text
data/cloud_service_logs.csv
```

The dataset is a synthetic cloud service log dataset. Each row represents one request and includes service name, endpoint, HTTP status code, response time, region, and error type.

## Project Structure

```text
mini_project2/
  data/
    cloud_service_logs.csv

  mapreduce/
    mapper_request_count.py
    mapper_server_errors.py
    mapper_slow_endpoints.py
    reducer_sum.py

  ray/
    degraded_service_detection.py

  outputs/
    request_count_by_service.txt
    server_error_count_by_service.txt
    top10_slow_endpoints.txt
    ray_degraded_services.txt
    ray_degraded_service_metrics.csv
    runtime_results.txt
    validation_example.txt

  evidence/
    selected_evidence_summary.txt
```

## MapReduce Jobs

### Job 1: Request Count by Service

```bash
hadoop jar "$STREAM_JAR" \
  -D mapreduce.framework.name=local \
  -files mapreduce/mapper_request_count.py,mapreduce/reducer_sum.py \
  -input data/cloud_service_logs.csv \
  -output outputs_hadoop/request_count \
  -mapper mapper_request_count.py \
  -reducer reducer_sum.py
```

### Job 2: Server Error Count by Service

```bash
hadoop jar "$STREAM_JAR" \
  -D mapreduce.framework.name=local \
  -files mapreduce/mapper_server_errors.py,mapreduce/reducer_sum.py \
  -input data/cloud_service_logs.csv \
  -output outputs_hadoop/server_errors \
  -mapper mapper_server_errors.py \
  -reducer reducer_sum.py
```

### Job 3: Top 10 Slow Endpoints

```bash
hadoop jar "$STREAM_JAR" \
  -D mapreduce.framework.name=local \
  -files mapreduce/mapper_slow_endpoints.py,mapreduce/reducer_sum.py \
  -input data/cloud_service_logs.csv \
  -output outputs_hadoop/slow_endpoints \
  -mapper mapper_slow_endpoints.py \
  -reducer reducer_sum.py
```

## Ray Degraded-Service Detection

Activate the virtual environment first:

```bash
source .venv/bin/activate
```

Run:

```bash
python ray/degraded_service_detection.py \
  data/cloud_service_logs.csv \
  outputs/ray_degraded_services.txt
```

The Ray program uses `@ray.remote` tasks to process chunks of the dataset in parallel. Each task calculates partial service-level metrics, and the driver merges the partial results before applying degraded-service rules.

## Outputs

```text
outputs/request_count_by_service.txt
outputs/server_error_count_by_service.txt
outputs/top10_slow_endpoints.txt
outputs/ray_degraded_services.txt
outputs/ray_degraded_service_metrics.csv
outputs/runtime_results.txt
outputs/validation_example.txt
```

## Validation

Validation evidence is stored in:

```text
outputs/validation_example.txt
```

It includes an input-output trace for one selected log record and a manual degraded-service calculation using service-level counts and rates.

## Notes on Anonymisation

Reports and screenshots should not include student names, student IDs, group IDs, cloud account identifiers, real bucket names, usernames, or identity-revealing file paths.
