FROM python:3.12-slim
WORKDIR /worker
COPY runner.py /worker/runner.py
USER 65534:65534
ENTRYPOINT ["python", "-I", "-u", "/worker/runner.py"]
