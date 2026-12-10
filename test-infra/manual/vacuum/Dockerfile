# The manual-test setup's vacuum (vacuum.py): built by test-infra/manual/up.sh and imported into
# k3s as da-manual-vacuum:dev, run every 10 minutes by the CronJob `vacuum`. Its packages take
# their newest versions at build time.
FROM python:3.15-slim
RUN pip install --no-cache-dir deltalake boto3
COPY vacuum.py /vacuum.py
CMD ["python", "-u", "/vacuum.py"]
