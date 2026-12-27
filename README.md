# Real-Time AI Data Platform

## Start
    docker compose up -d
## Check (both should say "healthy")
    docker compose ps
## Make sample data
    python generate.py
## Stop and delete everything, including database data
    docker compose down -v
