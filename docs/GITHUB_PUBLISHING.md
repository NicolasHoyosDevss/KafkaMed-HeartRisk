# Publishing KafkaMed to GitHub

Use this checklist before pushing the repository.

## 1. Verify the project

```powershell
python -m unittest discover -s tests -v
docker compose config --quiet
```

Optional end-to-end smoke test:

```powershell
docker compose up --build -d
docker compose run --rm producer --max-messages 5 --interval-seconds 0.1
curl http://localhost:5000/stats
```

## 2. Check ignored files

The repository should not include:

- `.venv/`
- `.env`
- `.atl/`
- `__pycache__/`
- `kaggle.json`
- private keys or certificates

## 3. Initialize Git, if needed

```powershell
git init
git add .
git status
```

Review the staged files carefully.

## 4. Create the initial commit

Use a conventional commit message:

```powershell
git commit -m "feat: add KafkaMed streaming analytics platform"
```

Do not add AI attribution or `Co-Authored-By` trailers.

## 5. Add your GitHub remote

Replace `<your-user>` and `<your-repo>`:

```powershell
git branch -M main
git remote add origin https://github.com/<your-user>/<your-repo>.git
git push -u origin main
```

## 6. Suggested repository description

```text
Real-time cardiac risk monitoring pipeline with Kafka, Spark Structured Streaming, scikit-learn, MongoDB, Flask, Docker Compose, and Power BI.
```

## 7. Suggested topics

```text
kafka, spark, pyspark, mongodb, flask, docker, machine-learning, powerbi, streaming, big-data
```
