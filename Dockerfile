FROM python:3.12-slim

WORKDIR /srv/autorecruiter

ENV TZ="Europe/Moscow"

RUN apt-get update && \
    apt-get install -y --no-install-recommends curl && \
    rm -rf /var/lib/apt/lists/*

COPY requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY ./app app
COPY ./backend/ backend
COPY ./autohunt-frondend/dist frontend/dist

EXPOSE 8000
CMD ["python", "-m", "uvicorn", "backend.app.main:app", "--host", "0.0.0.0", "--port", "8000"]
