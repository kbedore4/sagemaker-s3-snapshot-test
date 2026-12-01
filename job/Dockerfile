# Image for the SageMaker Processing steps. CDK builds it and pushes it to ECR on deploy.
FROM public.ecr.aws/docker/library/python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /opt/program

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY snapshot_job ./snapshot_job
ENV PYTHONPATH=/opt/program

ENTRYPOINT ["python", "-m", "snapshot_job"]
