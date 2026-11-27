FROM python:3.12-slim

# MIS: SQL API (FastAPI) + dashboard. duckdb phải cùng phiên bản với warehouse (Airflow, dbt)
RUN pip install --no-cache-dir fastapi==0.162.0 starlette==1.10.0 uvicorn==0.54.0 duckdb==1.5.6

WORKDIR /opt/project
ENV PYTHONPATH=/opt/project
EXPOSE 8000
CMD ["uvicorn", "src.etl.load.app:app", "--host", "0.0.0.0", "--port", "8000"]
