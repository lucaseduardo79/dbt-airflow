FROM apache/airflow:2.10.0
ADD requirements.txt .
RUN pip install --trusted-host files.pythonhosted.org --trusted-host pypi.org --trusted-host pypi.python.org -r requirements.txt