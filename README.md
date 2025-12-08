# Project Report: Real-Time Ad Targeting Engine

**Authors:** Natthaphat Punchaarnon (6580468) and Yueh-Hsuan Wu (6580150)

## Problem Statement and Solution

**Problem:** Traditional advertising systems often rely on batch processing, which requires analyzing data snapshots overnight. This delay frequently results in the serving of irrelevant ads by the time they reach the users. To address this, platforms need the ability to analyze user behaviors, such as views, cart-related actions, and purchases, as they occur to serve relevant ads in real-time.

**Solution:** The proposed solution (and what our project hopes to accomplish) is a streaming pipeline designed to process user behaviors in real-time, providing a scalable foundation for handling massive volumes of data.

## Dataset and Technology

### Data Source

The project utilizes the "eCommerce behavior data from multi category store" available on Kaggle.

Link: https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store

* **Volume:** Approximately 285 million user events, including views, cart interactions, and purchases. In particular, 42 million user events in October 2019 was chosen for the simulation.
* **Attributes:** The dataset includes fields such as `event_time`, `event_type`, `product_id`, `category_id`, `brand`, `price`, `user_id`, and `user_session`.

### Technology Stack

The system is fully containerized using Docker and Docker Compose.

| Component | Technology | Role |
| :--- | :--- | :--- |
| **Language** | Python (PySpark, Streamlit) | Core programming language |
| **Ingestion** | Apache Kafka | Data ingestion |
| **Processing** | Apache Spark Streaming | Data processing |
| **Storage** | PostgreSQL | Data storage and management |
| **Interface** | Streamlit | User interface |

## Pipeline & Architecture

The data flows through the system in the following order:

**Simulator $\rightarrow$ Kafka $\rightarrow$ Spark $\rightarrow$ Postgres $\rightarrow$ Streamlit**

### Simulator

* **Role:** Simulates real-time user behavior.
* **Replay:** Ingests the dataset in chunks using pandas.
* **Integration:** Serializes raw CSV rows into JSON objects and publishes messages to the `click_stream` Kafka topic.
* **Control:** Includes a time delay mechanism to control speed.

### Apache Kafka

* **Role:** Acts as a high-throughput message bus and buffer.
* **Decoupling:** Separates the Simulator from Spark to prevent them from interfering with each other.
* **Buffering:** Uses the `click_stream` topic as temporary storage to handle traffic bursts without system failure.
* **Reliability:** Persists logs and waits for Spark to restart to continue streaming.

### Apache Spark

* **Role:** Performs stateful processing and Machine Learning (ML) inference.
* **Stateful Aggregation:** Implements watermarking with a 10-minute window to handle late data and maintain user state.
* **Feature Engineering:** Aggregates `total_spend` (sum) and `total_clicks` (count) per user in real-time.
* **Inference:** Loads a pre-trained K-Means Clustering model directly in micro-batches for efficient processing.

### PostgreSQL

* **Role:** Serves as the storage layer using PostgreSQL 16 running in Docker.
* **Schema:** Uses a `user_profiles` table to store the latest state (profile) of every user.
* **Write Strategy:** Spark writes to the database via JDBC in append mode.
* **Performance:** Enables sub-second query latency for the frontend dashboard.

### Streamlit

* **Role:** Provides an interactive live dashboard.
* **Dual Consumption:** Connects to Kafka for raw live-feed visualization and PostgreSQL for aggregated analytics.
* **Controls:** A multi-threaded architecture allows users to start or stop the backend simulator directly from the UI.
* **Deployment:** The application is fully Dockerized and auto-discovers network services via environment variables.

## Machine Learning Strategy

The system moves from static rules to dynamic, behavior-based targeting using a pre-trained K-Means Clustering model.

* **Model:** K-Means Clustering with $k=3$
* **Input Features:** A vector consisting of `[total_clicks, total_spend]`
* **Segmentation Logic:**
    * **Cluster 0:** Low Spend $\rightarrow$ Targeted with "Budget / New User Promo"
    * **Cluster 1:** Mid Spend $\rightarrow$ Targeted with "Bundle Deals Promo"
    * **Cluster 2:** High Spend $\rightarrow$ Targeted with "High Value Electronics Promo"

## Results

Our pipeline successfully demonstrated end-to-end real-time processing. The screenshot below captures the engine in action, showing users correctly being targeted with ads based on their real-time activity.

![Ad Targeting Results](markdown screenshot/Results.png)

1.  **Latency:** The system achieves sub-second latency from "Click" (Simulator) to "Updated Profile" (Database).
2.  **Accuracy:** The K-Means model correctly identified high-value users (e.g., users with >$15,000 spend) and assigned them the "Premium Electronics" strategy automatically.
3.  **State Management:** Spark successfully maintained user state across multiple events, accumulating spend rather than treating each event in isolation.

## Challenges

During the development and implementation of the engine, we encountered some notable issues, such as:

* **Dataset:** While the dataset we used is relatively clean, there were missing product labels on many user events within the dataset (most likely due to the products being unlabeled).
* **Performance:** We noticed a noticeable performance drop when loading ML models to Spark (compared to older static rule-based systems we used).
* **Visualization:** We found issues related to Streamlit, specifically visual flickering during graph updates and limited UI customization options.

## Conclusion

We have successfully shifted from batch to real-time data processing. Our implemented infrastructure is highly scalable with fully containerized system and application. The created engine provides dynamic and relevant ad targeting with K-Means Clustering.

**Future works that can be done:**

* Front-end improvements (or migrate away from Streamlit entirely)
* General performance improvements
* Move from simulation to real-world user event streams
* Deploy the containers on Cloud Services (like AWS)

## How To Run (step-by-step)

1. Clone this repository
2. Make sure that Docker Desktop is open (we recommend allocating at least 4GB RAM)
3. Open terminal and move to the cloned repository's directory
4. Run `cd docker` then `docker compose up -d --build`
6. Click this link (http://localhost:8501/) and check out what the app has to offer
7. **Note:** While it rarely occurs, if the user profile database is still empty after a certain period of time, retry `docker compose up -d --build` (we aren't sure why this happens).
8. **Optional but recommmended:** Run `docker compose down` once you stopped using the app