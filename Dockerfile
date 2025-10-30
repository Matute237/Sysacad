FROM python:3.10-slim-bullseye

ENV FLASK_CONTEXT=production
ENV PYTHONUNBUFFERED=1
ENV PATH=$PATH:/home/sysacad/.local/bin

RUN useradd --create-home --home-dir /home/sysacad sysacad
RUN apt-get update && \
    apt-get install -y python3-dev build-essential libpq-dev python3-psycopg2 curl htop iputils-ping && \
    apt-get purge -y --auto-remove -o APT::AutoRemove::RecommendsImportant=false && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

USER sysacad

# Copiamos TODO el proyecto
COPY . .

RUN pip install --no-cache-dir -r requirements.txt

EXPOSE 5000

CMD ["python", "app.py"]
