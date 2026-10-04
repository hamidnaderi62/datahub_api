FROM python:3.10

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN addgroup --system app && adduser --system --ingroup app --home /home/app app \
    && mkdir -p /home/app \
    && chown -R app:app /app /home/app
USER app

EXPOSE 8001

ENV PYTHONUNBUFFERED=1
ENV HOME=/home/app


CMD ["gunicorn", "datahub_api.wsgi:application", "--bind", "0.0.0.0:8001", "--workers", "3", "--access-logfile", "-"]
