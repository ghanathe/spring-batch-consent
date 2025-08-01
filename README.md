# Spring Batch Consent Processing

This project implements a Spring Batch application to process `terms_conditions` records from one MySQL 8 database and insert corresponding `data_sharing_consent` records into another MySQL 8 database, ensuring exactly-once processing. It runs on a local Kubernetes cluster (Docker Desktop) and is designed to handle 10 million `terms_conditions` records and 6 million `data_sharing_consent` records, with fault tolerance and scalability.

## Project Overview
- **Purpose**: Reads `customer_id` and `acceptance_date` from the `terms_conditions` table in the `termsdb` database. For each record not present in the `data_sharing_consent` table in the `consentdb` database, inserts a new record with `customer_id` and `create_date` (set to `acceptance_date`). Uses partitioning for scalability and `ON DUPLICATE KEY UPDATE` for idempotency.
- **Technologies**:
  - Spring Boot 3.3.4
  - Spring Batch 5.x
  - MySQL 8 (three databases: `termsdb`, `consentdb`, `batchdb` for job repository)
  - Docker and Docker Compose
  - Kubernetes (Docker Desktop)
- **Key Features**:
  - Exactly-once processing via idempotent writes and checkpointing.
  - Fault tolerance with retries (limit: 3) and skips (limit: 100).
  - Scalable partitioning (10 partitions for 10M records).
  - Actuator endpoint for monitoring (`/actuator/batch`).
- **Directory Structure**:
  ```
  spring-batch-consent/
  ├── src/
  │   ├── main/
  │   │   ├── java/com/example/batch/
  │   │   │   ├── Application.java
  │   │   │   └── ConsentJobConfig.java
  │   │   └── resources/
  │   │       └── application.properties
  ├── kubernetes/
  │   ├── configmap.yaml
  │   ├── secrets.yaml
  │   ├── mysql-terms-deployment.yaml
  │   ├── mysql-consent-deployment.yaml
  │   ├── mysql-job-repository-deployment.yaml
  │   ├── terms-init-sql-configmap.yaml
  │   ├── consent-init-sql-configmap.yaml
  │   ├── deployment.yaml
  │   └── job.yaml
  ├── docker-compose.yml
  ├── Dockerfile
  ├── pom.xml
  ├── init-terms.sql
  ├── init-consent.sql
  └── README.md
  ```

## Prerequisites
- **Docker Desktop**: With Kubernetes enabled.
- **Maven**: Version 3.6+ for building the project.
- **kubectl**: Configured to interact with Docker Desktop’s Kubernetes cluster.
- **MySQL Client**: For verifying database contents (optional).
- **Hardware**: Allocate at least 4 CPUs and 8GB RAM to Docker Desktop.

## Setup Instructions
1. **Enable Kubernetes in Docker Desktop**:
   - Open Docker Desktop > Settings > Kubernetes > Check "Enable Kubernetes" > Apply & Restart.
   - Verify: `kubectl cluster-info`.

2. **Clone or Create Project Directory**:
   ```bash
   mkdir spring-batch-consent
   cd spring-batch-consent
   mkdir -p src/main/java/com/example/batch src/main/resources kubernetes
   ```
   - Copy all provided files (e.g., `Application.java`, `ConsentJobConfig.java`, `pom.xml`, `docker-compose.yml`, `init-terms.sql`, `init-consent.sql`, and Kubernetes manifests) into the appropriate directories as per the structure above.

3. **Set Up MySQL Databases Locally**:
   - Run Docker Compose to start three MySQL 8 containers:
     ```bash
     docker-compose up -d
     ```
   - Verify containers are running:
     ```bash
     docker ps
     ```
   - Check database connectivity:
     ```bash
     mysql -h localhost -P 3306 -u termsuser -pterms-pass termsdb
     mysql -h localhost -P 3307 -u consentuser -pconsent-pass consentdb
     mysql -h localhost -P 3308 -u batchuser -pbatch-pass batchdb
     ```
   - The `init-terms.sql` and `init-consent.sql` scripts initialize `termsdb` with 10 `terms_conditions` records and `consentdb` with 6 `data_sharing_consent` records for testing.

4. **Build the Application**:
   ```bash
   mvn clean package
   ```
   - This creates `target/spring-batch-consent-0.0.1-SNAPSHOT.jar`.
   - If errors occur, check `pom.xml` for correct dependencies and ensure `Application.java` is in `src/main/java/com/example/batch/`.

5. **Build Docker Image**:
   ```bash
   docker build -t spring-batch-consent:latest .
   ```

6. **Deploy to Kubernetes**:
   - Apply Kubernetes manifests:
     ```bash
     kubectl apply -f kubernetes/terms-init-sql-configmap.yaml
     kubectl apply -f kubernetes/consent-init-sql-configmap.yaml
     kubectl apply -f kubernetes/mysql-terms-deployment.yaml
     kubectl apply -f kubernetes/mysql-consent-deployment.yaml
     kubectl apply -f kubernetes/mysql-job-repository-deployment.yaml
     kubectl apply -f kubernetes/configmap.yaml
     kubectl apply -f kubernetes/secrets.yaml
     kubectl apply -f kubernetes/deployment.yaml
     ```
   - Verify pods and services:
     ```bash
     kubectl get pods
     kubectl get services
     ```

## Running the Batch Job
1. **Start the Batch Job**:
   - Deploy the Kubernetes Job to run `consentJob`:
     ```bash
     kubectl apply -f kubernetes/job.yaml
     ```
   - Monitor job status:
     ```bash
     kubectl get jobs
     kubectl logs -l job-name=spring-batch-consent-job
     ```

2. **Verify Results**:
   - Check the `data_sharing_consent` table for new records (`customer_id` 7-10, with `create_date` matching `acceptance_date`):
     ```bash
     mysql -h localhost -P 3307 -u consentuser -pconsent-pass consentdb -e "SELECT * FROM data_sharing_consent;"
     ```
   - Monitor job execution via Actuator:
     ```bash
     curl http://localhost:30080/actuator/batch
     ```

3. **Test Fault Tolerance**:
   - Simulate a failure by deleting the application pod:
     ```bash
     kubectl delete pod -l app=spring-batch-consent
     ```
   - The job resumes from the last checkpoint, ensuring no duplicate records due to `ON DUPLICATE KEY UPDATE`.

## Scaling for Production
- **Large Datasets**: For 10M `terms_conditions` records, modify `init-terms.sql` to generate larger datasets (e.g., change `LIMIT 10` to `LIMIT 10000000`).
- **Partitioning**: The `CustomerIdRangePartitioner` divides records into 10 partitions (1M records each). Adjust `gridSize` in `masterStep` for different partition counts.
- **Kubernetes Scaling**: Increase replicas in `deployment.yaml` or use Horizontal Pod Autoscaling for production.

## Troubleshooting
- **Maven Build Errors**:
  - Ensure `pom.xml` specifies `<mainClass>com.example.batch.Application</mainClass>`.
  - Run `mvn clean package -X` for detailed logs.
  - Clear Maven cache if version issues occur: `mvn dependency:purge-local-repository`.
- **Database Connectivity**:
  - Verify MySQL containers are running: `docker ps`.
  - Check Kubernetes services: `kubectl get services`.
  - Ensure `configmap.yaml` URLs match database configurations.
- **Job Failures**:
  - Inspect logs: `kubectl logs -l job-name=spring-batch-consent-job`.
  - Verify partition ranges (`minValue`, `maxValue`) in logs.
- **Port Conflicts**: If ports 3306-3308 are in use, modify `docker-compose.yml` to use different ports.

## Clean Up
- Stop and remove Docker containers:
  ```bash
  docker-compose down
  ```
- Delete Kubernetes resources:
  ```bash
  kubectl delete -f kubernetes/
  ```

## Notes
- **Exactly-Once Processing**: Achieved via `ON DUPLICATE KEY UPDATE`, Spring Batch checkpointing, and a MySQL job repository (`batchdb`).
- **Local Testing**: Uses sample data (10 `terms_conditions` and 6 `data_sharing_consent` records). Expected output: 4 new `data_sharing_consent` records (`customer_id` 7-10).
- **Dependencies**: Spring Boot 3.3.4, Spring Batch 5.x, MySQL Connector 8.0.33.
- **Actuator**: Exposes `/actuator/batch` for job monitoring.

For questions or issues, refer to the logs or update the configuration as needed for your environment.