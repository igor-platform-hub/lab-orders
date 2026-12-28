FROM python:3.12-alpine
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY app.py /app/app.py
RUN mkdir -p /data && chown -R 65532:65532 /data
USER 65532:65532
EXPOSE 8081
ENTRYPOINT ["python", "-u", "/app/app.py"]
