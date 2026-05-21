# KafkaMed ? API Reference

Base URL:

```text
http://localhost:5000
```

## Endpoints

| Method | Endpoint | Description |
|---|---|---|
| GET | `/` | API health check. |
| GET | `/patients?limit=N` | Patient records with prediction metadata. |
| GET | `/predictions?limit=N` | Prediction documents, newest first. |
| GET | `/stats` | Aggregated totals and risk counts. |
| GET | `/risk-summary` | Count grouped by `risk_status`. |

## Examples

```powershell
curl http://localhost:5000/
curl http://localhost:5000/stats
curl "http://localhost:5000/predictions?limit=5"
curl http://localhost:5000/risk-summary
```

## Example `/stats` response

```json
{
  "total": 17,
  "avg_probability": 0.230109,
  "high_risk": 3,
  "low_risk": 14
}
```

## Example prediction response

```json
{
  "patient_data": {
    "Age": 49,
    "Sex": "F",
    "ChestPainType": "NAP"
  },
  "prediction": 0,
  "probability": 0.236617,
  "risk_status": "LOW",
  "timestamp": "Thu, 21 May 2026 00:11:22 GMT"
}
```
