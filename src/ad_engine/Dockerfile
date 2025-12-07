FROM python:3.9-slim

# Set working directory inside the container
WORKDIR /app

# Install dependencies
RUN apt-get update && apt-get install -y \
    libpq-dev gcc curl \
    && rm -rf /var/lib/apt/lists/*

# Install Docker CLI (so the dashboard can check if Spark is alive)
RUN curl -fsSL https://get.docker.com -o get-docker.sh && sh get-docker.sh

# Install Python libraries
RUN pip install streamlit pandas sqlalchemy psycopg2-binary kafka-python numpy

# Copy code into the container
COPY . /app

# Expose the port Streamlit runs on
EXPOSE 8501

# Command to run the app
CMD ["streamlit", "run", "src/ad_engine/App.py", "--server.port=8501", "--server.address=0.0.0.0"]