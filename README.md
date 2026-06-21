docker-compose up -d
docker logs -f abc_bank_db2
docker exec -it abc_bank_db2  ls -l /tmp 

py pipeline.py --run_date 2025-02-03
py spark_pipeline.py --run_date 2025-02-03
spark-submit spark_pipeline.py --run_date 2025-02-03

install 
pip install ibm_db_sa #DB2
pip install ibm_db