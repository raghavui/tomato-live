FROM python:3.13-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py store.py dispatch.py support.py ./
ENV DATABASE=/data/tomato.sqlite PORT=8000
RUN mkdir /data && chown nobody /data
USER nobody
CMD ["sh","-c","exec uvicorn app:app --host 0.0.0.0 --port $PORT"]
