# The manual-test setup's loader (loader.py): built by test-infra/manual/up.sh and imported into
# k3s as da-manual-loader:dev. Its packages take their newest versions at build time.
FROM python:3.15-slim
RUN pip install --no-cache-dir "psycopg[binary]" "PyMySQL[rsa]"
COPY loader.py /loader.py
USER 65532
CMD ["python", "-u", "/loader.py"]
