# NYC Taxi Trips Advanced Analytics

A comprehensive big data analytics project analyzing NYC taxi trip data using machine learning, clustering, and real-time streaming technologies.

**Team Members:** Noura, Abeer, Mariam, Enas

---

## 📋 Project Overview

This project performs advanced analytics on NYC taxi trip data to uncover patterns, predict tipping behavior, and process real-time streaming data. The analysis includes exploratory data analysis, machine learning classification, clustering algorithms, and a real-time data pipeline using Apache Kafka and Apache Flink.

---

## 🎯 Project Objectives

1. **Exploratory Data Analysis (EDA)**: Analyze trip patterns, passenger behavior, and temporal trends
2. **Classification**: Predict whether a trip will receive a high tip (>20%)
3. **Clustering**: Group similar trip patterns based on distance, duration, and tipping behavior
4. **Real-time Streaming**: Build a streaming pipeline to process live taxi trip data

---

## 📊 Dataset

The project uses NYC Taxi Trip data containing:
- **Trip data**: pickup/dropoff locations, timestamps, distances, durations
- **Fare data**: fare amounts, tips, tolls, total amounts
- **Metadata**: medallion IDs, vendor IDs, passenger counts

After cleaning, the dataset contains approximately **70M trips** (without outliers) and **81M trips** (with outliers).

---

## 🔧 Data Processing Pipeline

### Data Cleaning Steps

1. **Extract CSV files** from source
2. **Clean column names** and standardize schema
3. **Select required columns**:
   - Trip data: medallion, hack_license, vendor_id, pickup_datetime, dropoff_datetime, passenger_count, trip_distance, coordinates
   - Fare data: fare_amount, tip_amount
4. **Inner join** on medallion, hack_license, vendor_id, and pickup_datetime
5. **Handle missing values** through imputation
6. **Create flagged columns** for data quality
7. **Feature engineering**:
   - trip_duration
   - tip_percentage
   - hour_of_day, day_of_week, day_of_month, month, year

### Output Format
Cleaned data saved as **Parquet files** for efficient processing.

---

## 📈 Exploratory Data Analysis

### Trip Analysis
- **Total trips**: 70M (without outliers), 81M (with outliers)
- **Average trip distance**: 1.87-2.88 miles
- **Average trip duration**: 10.11-12.52 minutes
- **Top pickup/dropoff zones**: Concentrated in central Manhattan

### Passenger Analysis
- **Average passenger count**: 2 passengers per trip
- **Tip patterns**: Higher tips correlated with:
  - Single passengers
  - Mid-range fares ($10-$20)
  - Tip percentage distribution shows 30-40% of trips have 0-10% tips

### Time Analysis
- **Peak hours**: 6 PM - 8 PM (evening rush hour)
- **Busiest days**: Weekdays (especially Friday-Saturday)
- **Seasonal patterns**: Higher activity in October-November

### Key Insights
- Most trips are short-distance (under 5 miles) and quick (under 15 minutes)
- Manhattan's financial district and midtown are hotspots for pickups/dropoffs
- Evening hours see the highest trip volumes
- Nearly 50% of trips result in no tip or minimal tipping

---

## 🤖 Machine Learning Models

### Classification Task: High Tip Prediction

**Target Variable**: Binary classification - High tip (tip_percentage > 20%) vs. Normal tip

**Features Used**:
- trip_distance
- trip_duration  
- fare_amount
- pickup/dropoff coordinates (latitude, longitude)
- passenger_count

### Model Performance

| Model | Accuracy | Precision | Recall | F1-Score |
|-------|----------|-----------|--------|----------|
| **Logistic Regression** | 0.5527 | 0.5506 | 0.5527 | 0.5459 |
| **Decision Tree** | 0.5754 | 0.5744 | 0.5754 | 0.5690 |
| **Random Forest** | 0.5755 | 0.5767 | 0.5755 | 0.5626 |

### Feature Importance (Decision Tree)
1. **trip_distance**: 0.5123 (most important)
2. **pickup_latitude**: 0.2035
3. **fare_amount**: 0.1311
4. **dropoff_longitude**: 0.0768
5. **dropoff_latitude**: 0.0416
6. **pickup_longitude**: 0.0345

**Key Finding**: Trip distance is the strongest predictor of high tips, accounting for over 50% of the model's decision-making.

---

## 🎲 Clustering Analysis

### KMeans Clustering

**Features**: trip_distance, trip_duration, tip_percentage

**Optimal Clusters**: 3 (determined via Elbow Method)

**Silhouette Score**: 0.484 (moderate clustering quality)

### Cluster Characteristics

| Cluster | Avg Distance (mi) | Avg Duration (min) | Avg Tip % |
|---------|-------------------|-------------------|-----------|
| **0** | 2.11 | 10.72 | 21.80 |
| **1** | 1.97 | 10.41 | 0.86 |
| **2** | 11.04 | 32.38 | 11.45 |

**Interpretation**:
- **Cluster 0**: Short trips with high tips (generous tippers)
- **Cluster 1**: Short trips with minimal tips (budget-conscious riders)
- **Cluster 2**: Long trips with moderate tips (airport/suburban trips)

### DBSCAN Clustering (Geospatial)

Applied to pickup locations to identify hotspots:
- **Cluster 0**: Dense cluster in central Manhattan (~74.0° longitude, 40.75° latitude)
- **Outliers**: Likely airport trips (JFK, LaGuardia)

---

## ⚡ Real-Time Streaming Pipeline

### Architecture

```
CSV Data → Python Producer → Kafka Topics → Flink Processing → Kafka Sinks
```

### Components

1. **Python Producer Script**
   - Reads first 300 rows from CSV
   - Simulates streaming with random delays (1-5 seconds)
   - Publishes to Kafka topic: `trips_raw`

2. **Kafka Topics**
   - **DriverChanges**: 60,272 messages
   - **Fares**: 884,790 messages  
   - **Rides**: 1,775,422 messages
   - **high_tip_fares**: 3,933 messages (filtered output)
   - **avg_tip_per_minute**: 1,240 messages (aggregated output)

3. **Flink SQL Processing**
   - Reads from Kafka topics as streaming tables
   - Applies windowing functions (1-minute tumbling windows)
   - Filters high-tip fares (tip > average AND tip > $10)
   - Computes real-time aggregations

### Sample Queries

**High Tip Detection:**
```sql
INSERT INTO high_tip_fares
SELECT *
FROM (
  SELECT *,
    AVG(tip) OVER (ORDER BY payTime ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS avg_tip
  FROM Fares
)
WHERE tip > avg_tip AND tip > 10;
```

**Average Tip Per Minute:**
```sql
INSERT INTO avg_tip_per_minute
SELECT
  TUMBLE_START(payTime, INTERVAL '1' MINUTE),
  TUMBLE_END(payTime, INTERVAL '1' MINUTE),
  AVG(tip)
FROM Fares
GROUP BY TUMBLE(payTime, INTERVAL '1' MINUTE);
```

---

## 🛠️ Technologies Used

### Data Processing
- **Apache Spark**: Large-scale data cleaning and transformation
- **Parquet**: Efficient columnar storage format
- **Python**: Data preprocessing and feature engineering

### Machine Learning
- **Scikit-learn**: Classification models (Logistic Regression, Decision Tree, Random Forest)
- **KMeans**: Clustering algorithm
- **DBSCAN**: Density-based spatial clustering

### Streaming
- **Apache Kafka**: Distributed message broker
- **Apache Flink**: Stream processing engine
- **Kafka UI**: Topic monitoring and visualization

### Visualization
- **Matplotlib/Seaborn**: Statistical plots
- **Folium**: Interactive map visualizations
- **Plotly**: 3D cluster visualizations

---

## 📊 Key Results Summary

### EDA Insights
- 70M+ trips analyzed
- Peak activity: 6-8 PM on weekdays
- Average trip: 1.87 miles, 10.11 minutes
- Top zones: Midtown Manhattan, Financial District

### Classification Performance
- Best model: Random Forest (57.55% accuracy)
- Trip distance is the strongest predictor
- Models show moderate performance due to tipping variability

### Clustering Findings
- 3 distinct trip patterns identified
- Geographic clusters centered in Manhattan
- Tip behavior varies significantly by cluster

### Streaming Capabilities
- Real-time tip anomaly detection
- 1-minute windowed aggregations
- Successfully processed 300+ records/second

---

## 🔮 Future Enhancements

1. **Model Improvements**
   - Feature engineering (weather, events, holidays)
   - Deep learning models (LSTM for time series)
   - Ensemble methods

2. **Streaming Enhancements**
   - Real-time dashboards
   - Alerting system for anomalies
   - Integration with prediction models

3. **Additional Analysis**
   - Driver performance metrics
   - Route optimization
   - Demand forecasting

4. **Scalability**
   - Distributed training on full dataset
   - GPU acceleration for deep learning
   - Cloud deployment (AWS/GCP)

---

## 👥 Contributors

- **Noura** - Data Cleaning, EDA
- **Abeer** - Machine Learning, Classification
- **Mariam** - Clustering Analysis
- **Enas** - Streaming Pipeline, Real-time Processing
