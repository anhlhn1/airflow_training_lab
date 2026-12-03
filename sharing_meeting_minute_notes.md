
I. Pre-requisites
    1. Basic understanding of Airflow concepts (DAGs, tasks, operators)
    2. Access to Airflow environment
    3. PostgreSQL database setup
    4. Python environment with necessary libraries installed
    5. Docker compose for all of these setup

II. Labs
1. Functional Requirement
    1. Dev 1 DAG
        1. catchup=False
            if catchup=True, pause some days, -> scheduler will auto create queued DAGRuns for missing ones
                -> Browse DAG Runs -> Search & Change state to Success

        2. schedule_interval=hourly

        3. follow the stitching logic between GTP-U and GTP-C:
            - Get the real data from netflow and gtp-c tables
            - Create these new tables in postgresql: give me DDL to do it + insert statement for dummy data

    2. Test 1 DAG
        1. Unittest
            - sql files for each logic/sub-logic
            - test per CTE

        2. Integration test
            execution_date
            - DAG run 1: select where eventminute BETWEEN 202612010000 AND 202612010010
            - DAG run 2: select where eventminute BETWEEN 202612010010 AND 202612010020

        3. Performance test
            - create big dummy data - simulate SPIKE

        *TAKE ONWERSHIP*

    3. Deploy 1 DAG
        1. Deploy via make
        2. Before deploying change, must pause the existing one


2. Non-Functional Requirement
    1. Design
        1. Idempotency
            1. Each batch must be able to select 1 data partition specified by {{execution_date}} to process independently
            2. Need 1 scenario to demonstrate

        2. Retry
            1. [Clear task] or [Clear DAG Run] when need to retry
            2. Need 1 scenario to demonstrate retry mechanism

        3. Partition isolation per batch

        4. Computation isolation
            1. AVOID using Airflow workers (=PythonOperator) to process data using Python libs, we should execute queries using external system engines.
            2. Flexible

3. hourly_ip_flow_aggregate (TO-BE-BUILT)
    Requirement:

----
QnA
