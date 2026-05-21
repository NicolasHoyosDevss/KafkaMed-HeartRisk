# KafkaMed ? Power BI Guide

Power BI consumes the Flask API, not MongoDB directly. The dashboard should show the streaming predictions stored in MongoDB and exposed by Flask.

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

## Important aggregation rule

Use **Average** for `probability`, not **Sum**.

A probability is a value between 0 and 1. Summing probabilities makes the chart depend on the number of rows, not on the risk level. For charts that compare risk, use:

```text
Average of probability
```

For individual patient tables, use:

```text
Do not summarize
```

on fields such as `Age`, `MaxHR`, `Cholesterol`, and `probability`.

## KPI cards used in the dashboard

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

Recommended KPI layout:

```text
[Total Patients] [High Risk Patients] [Low Risk Patients] [Average Probability] [High Risk %]
```

Example from the current dashboard:

| KPI | Value |
|---|---:|
| Total Patients | 37 |
| High Risk Patients | 10 |
| Low Risk Patients | 27 |
| Average Probability | 0.29 |
| High Risk % | 27.03% |

## Current dashboard visuals

| Visual | Configuration | Purpose |
|---|---|---|
| Risk distribution | Pie/donut chart. Legend: `risk_status`. Values: count of `risk_status`. | Shows the HIGH vs LOW distribution. |
| Probability by age and risk | Clustered column chart. X: `patient_data.Age`. Y: average `probability`. Legend: `risk_status`. | Compares risk score by age. |
| Probability by chest pain type | Bar chart. Y: `patient_data.ChestPainType`. X: average `probability`. Legend: `risk_status`. | Shows which chest pain categories concentrate higher model risk. |
| Exercise angina vs MaxHR | Scatter chart. X: `patient_data.MaxHR`. Y: average `probability`. Legend: `patient_data.ExerciseAngina`. | Explores relation between maximum heart rate, angina and risk. |
| Correlation map | Scatter chart. X: `patient_data.Age`. Y: `patient_data.Cholesterol`. Size: average `probability`. Legend: `risk_status`. | Acts as a visual correlation map between age, cholesterol, risk probability and HIGH/LOW status. |
| Temporal alerts | Column chart. X: `timestamp`. Y: count of `risk_status`. Filter: `risk_status = HIGH`. | Shows how HIGH alerts appear over time. |
| Active alerts table | Table. Fields: Age, Sex, ChestPainType, MaxHR, Cholesterol, average/unsummarized probability, HeartDisease, risk_status, timestamp. Filter: `risk_status = HIGH`. | Lists high-risk active alerts for review. |

## Required visuals for the assignment

The current dashboard covers the required visualizations:

| Requirement | Dashboard visual |
|---|---|
| Risk distribution | Pie/donut chart: count of `risk_status` by `risk_status`. |
| Temporal evolution of alerts | Column chart: count of HIGH alerts by `timestamp`. |
| Correlated variables map | Scatter chart: Age vs Cholesterol, size by probability, legend by risk_status. |
| Active alerts table | Table filtered by `risk_status = HIGH`. |

## Temporal alerts setup

For the temporal chart, avoid counting all statuses together. Configure it like this:

```text
Visual: clustered column chart
X-axis: timestamp
Y-axis: Count of risk_status
Visual filter: risk_status = HIGH
```

For a small dataset, a column chart is clearer than a line chart because the events happen at specific timestamps. A line can imply continuous behavior that the data does not really have.

## Demo refresh flow

1. Send new messages:

```powershell
docker compose run --rm producer --max-messages 20 --interval-seconds 0.2
```

2. Wait for Spark to insert them. Check logs if needed:

```powershell
docker compose logs --tail=100 spark-consumer
```

3. Click `Refresh` in Power BI.

The expected behavior is:

```text
Producer sends rows -> Kafka receives events -> Spark inserts predictions -> API returns more rows -> Power BI updates after Refresh
```
