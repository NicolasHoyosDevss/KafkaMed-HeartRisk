# KafkaMed ? Power BI Guide

Power BI consumes the Flask API, not MongoDB directly.

## Data source

Use Power BI Desktop:

```text
Home -> Get data -> Web
```

URL:

```text
http://localhost:5000/predictions?limit=500
```

In Power Query:

1. Convert the JSON list to a table.
2. Expand the record columns.
3. Expand `patient_data`.
4. Apply changes.

## Recommended KPIs

Create these DAX measures. Replace `predictions` with your actual table name if Power BI used another name.

```DAX
Total Patients =
COUNTROWS(predictions)
```

```DAX
High Risk Patients =
CALCULATE(
    COUNTROWS(predictions),
    predictions[risk_status] = "HIGH"
)
```

```DAX
Low Risk Patients =
CALCULATE(
    COUNTROWS(predictions),
    predictions[risk_status] = "LOW"
)
```

```DAX
Average Probability =
AVERAGE(predictions[probability])
```

```DAX
High Risk % =
DIVIDE(
    [High Risk Patients],
    [Total Patients]
)
```

## Recommended visuals

| Visual | Fields |
|---|---|
| KPI cards | Total Patients, High Risk Patients, Low Risk Patients, Average Probability, High Risk %. |
| Risk distribution | Count of `risk_status` by `risk_status`. |
| Average risk by chest pain type | Average `probability` by `patient_data.ChestPainType`. |
| Age vs probability | X: `patient_data.Age`, Y: `probability`, legend: `risk_status`. |
| High-risk table | Age, Sex, ChestPainType, Cholesterol, MaxHR, probability, risk_status. |
| Temporal alerts | Count of rows by `timestamp`, filtered by `risk_status = HIGH`. |

## Demo refresh flow

1. Send new messages:

```powershell
docker compose run --rm producer --max-messages 20 --interval-seconds 0.2
```

2. Wait for Spark to insert them.
3. Click `Refresh` in Power BI.
