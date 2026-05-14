FROM asia-southeast1-docker.pkg.dev/infra-thelivingos/thelivingos/devops/docker-images/prefect:3.0.0-python3.11

WORKDIR /app
COPY . .

RUN pip install --no-cache-dir -r requirements.txt
