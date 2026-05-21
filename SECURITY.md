# Security Notes

KafkaMed is a local academic demo. It is not configured for production deployment.

## Local demo credentials

The Docker Compose setup uses local-only demo credentials by default:

```text
MONGO_ROOT_USERNAME=root
MONGO_ROOT_PASSWORD=example
```

These are not secrets. They are intentionally simple so the project can run locally without extra setup.

## Before publishing or deploying

- Do not commit `.env` files.
- Do not commit `kaggle.json`, private keys, certificates, or production credentials.
- Replace demo MongoDB credentials in `.env` for any shared environment.
- Do not expose MongoDB directly to the internet.
- Treat this as an academic analytics demo, not a clinical decision system.

## Ignored sensitive files

The repository ignores common local secret files through `.gitignore`, including:

- `.env`
- `.env.*`
- `kaggle.json`
- `*.pem`
- `*.key`
