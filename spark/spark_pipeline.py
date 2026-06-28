import argparse
import os
import urllib
from sqlalchemy import create_engine, inspect, text
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

os.environ['HADOOP_HOME'] = 'C:\\hadoop'
os.environ['PATH'] += os.pathsep + 'C:\\hadoop\\bin'
current_dir = os.path.dirname(os.path.abspath(__file__))

source_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'data')) #'../data/'
db2_table_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'db2')) #'../db2/'

def run_pipeline(run_date):
    jar_path = os.path.join(current_dir, 'db2jcc4.jar')
    spark = SparkSession.builder \
        .appName('ABC_bank_pipeline') \
        .config('spark.jars', jar_path) \
        .config('spark.driver.extraClassPath', jar_path) \
        .config('spark.executor.extraClassPath', jar_path) \
        .getOrCreate()

    try:
        df_accounts = spark.read.csv(f'{source_dir}/accounts.csv', header=True, inferSchema=True)
        df_branches = spark.read.csv(f'{source_dir}/branches.csv', header=True, inferSchema=True)
        df_customers = spark.read.csv(f'{source_dir}/customers.csv', header=True, inferSchema=True)
        df_txn = spark.read.csv(f'{source_dir}/transactions.csv', header=True, inferSchema=True)
    except Exception as e:
        print(f'Error reading files: {e}')
        raise

    # get transaction only for run_date
    df_txn_daily = df_txn.filter(F.to_date(F.col('txn_date')) == F.to_date(F.lit(run_date)))
    
    if df_txn_daily.isEmpty():
        print(f'No transactions found for date: {run_date}')
        raise ValueError(f'No transactions found for date: {run_date}')

    print(f'Found {df_txn_daily.count()} transactions for {run_date}')
    
    ####reject transactions
    #FK is not null
    df_txn_daily = df_txn_daily.withColumn(
        'reject_reason',
        F.when(F.col('account_id').isNull() | F.col('ref_branch').isNull(), 'Null FK')
         .when(F.col('amount').isNull() | (F.col('amount') < 0), 'Amount < 0 or null')
         .when(~F.col('txn_type').isin(['transfer', 'deposit', 'withdrawal']), 'Invalid txn_type')
         .when(~F.col('channel').isin(['mobile','atm', 'branch', 'internet']), 'Invalid channel')
         .when(~F.col('status').isin(['success', 'failed', 'pending']), 'Invalid status')
         .otherwise('')
    )

    df_rejected = df_txn_daily.filter(F.col('reject_reason') != '')
    df_clean_txn = df_txn_daily.filter(F.col('reject_reason') == '').drop('reject_reason')

    #save to parquet
    output_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'spark', 'output')) #'../spark/output'
    if not os.path.exists(output_dir):
        os.makedirs(output_dir)
        
    if not df_rejected.isEmpty():
        df_rejected.toPandas().to_csv(f'{output_dir}/rejected_{run_date}.csv', index=False)
        print(f'Rejected transactions saved to {output_dir}/rejected_{run_date}.csv')

    if df_clean_txn.isEmpty():
        print('No valid transactions to process.')
        raise ValueError(f'No valid transactions found for date: {run_date}')

    ### Clean data
    #FK is not null
    df_clean_acc = df_accounts.filter(F.col('account_id').isNotNull())
    df_clean_cust = df_customers.filter(F.col('customer_id').isNotNull())
    df_clean_branch = df_branches.filter(F.col('branch_id').isNotNull())

    #check datetime format
    df_clean_txn = df_clean_txn.withColumn('txn_datetime', F.to_timestamp('txn_datetime')) \
                               .withColumn('txn_date', F.to_date('txn_date'))
    df_clean_cust = df_clean_cust.withColumn('join_date', F.to_date('join_date'))
    df_clean_acc = df_clean_acc.withColumn('open_date', F.to_date('open_date'))

    #wrong business values
    df_clean_acc = df_clean_acc.filter((F.col('current_balance') > 0) & (F.col('credit_limit') > 0))

    df_clean_txn = df_clean_txn.withColumn('txn_id', F.split(F.col('txn_id'), '_').getItem(0)) #T0009252_DUP
    df_clean_txn = df_clean_txn.withColumn('status', F.when(F.col('status') == 'SUCC', 'success').otherwise(F.col('status'))) #SUCC -> success

    #drop duplicates 
    df_clean_txn = df_clean_txn.dropDuplicates()
    df_clean_cust = df_clean_cust.dropDuplicates()
    df_clean_acc = df_clean_acc.dropDuplicates()
    df_clean_branch = df_clean_branch.dropDuplicates()

    ###merge data
    df_merged = df_clean_txn.join(df_clean_acc, on='account_id', how='left') \
                            .join(df_clean_cust, on='customer_id', how='left') \
                            .join(df_clean_branch, df_clean_txn['ref_branch'] == df_clean_branch['branch_id'], how='left')

    #new columns
    df_merged = df_merged.withColumn('is_high_value', F.col('amount') >= 100000) \
                         .withColumn('year_month', F.date_format('txn_date', 'yyyy-MM')) \
                         .withColumn('is_weekend', F.dayofweek('txn_datetime').isin([1, 7])) \
                         .withColumn('hour', F.hour('txn_datetime'))
                         
    df_merged = df_merged.withColumn(
        'hour_bucket',
        F.when(F.col('hour').between(0, 5), 'night')
         .when(F.col('hour').between(6, 11), 'morning')
         .when(F.col('hour').between(12, 17), 'afternoon')
         .otherwise('evening')
    ).drop('hour')

    df_merged = df_merged.withColumn(
        'signed_amount',
        F.when(F.col('txn_type').isin(['deposit', 'refund']), F.col('amount'))
         .otherwise(-F.col('amount'))
    )

    window_spec = Window.partitionBy('account_id').orderBy('txn_datetime')
    df_merged = df_merged.withColumn('running_balance', F.sum('signed_amount').over(window_spec))

    #data mart
    df_mart = df_merged.groupBy('channel', 'segment').agg(
        F.avg('amount').alias('avg_amount'),
        F.sum('amount').alias('total_amount'),
        F.count('txn_id').alias('total_transactions'),
        F.countDistinct('customer_id').alias('total_customers'),
        F.max(F.when(F.col('txn_type') == 'deposit', F.col('amount'))).alias('max_deposit'),
        F.max(F.when(F.col('txn_type') == 'withdrawal', F.col('amount'))).alias('max_withdraw'),
        F.min(F.when(F.col('txn_type') == 'deposit', F.col('amount'))).alias('min_deposit'),
        F.min(F.when(F.col('txn_type') == 'withdrawal', F.col('amount'))).alias('min_withdraw')
    ).withColumn('run_date', F.lit(run_date))

    df_mart = df_mart \
        .withColumn('avg_amount', F.col('avg_amount').cast('decimal(20, 2)')) \
        .withColumn('total_amount', F.col('total_amount').cast('decimal(20, 2)')) \
        .withColumn('total_transactions', F.col('total_transactions').cast('integer')) \
        .withColumn('total_customers', F.col('total_customers').cast('integer')) \
        .withColumn('max_deposit', F.col('max_deposit').cast('decimal(20, 2)')) \
        .withColumn('max_withdraw', F.col('max_withdraw').cast('decimal(20, 2)')) \
        .withColumn('min_deposit', F.col('min_deposit').cast('decimal(20, 2)')) \
        .withColumn('min_withdraw', F.col('min_withdraw').cast('decimal(20, 2)')) \
        .withColumn('run_date', F.to_date(F.col('run_date')))
    
    df_mart = df_mart.fillna({'channel': 'Unknown', 'segment': 'Unknown','run_date': 'Unknown'})
    df_mart.show(5)

    #save to parquet
    try:
        df_mart.coalesce(1).write.mode('append').partitionBy('run_date').parquet(output_dir)
        print(f'Data successfully saved with partition run_date={run_date}')
        print(f'Output directory: {output_dir}')
    except Exception as e:
        print(f'Error saving data to parquet: {e}')
        raise

    #Upsert
    db2_password_escaped = urllib.parse.quote('P@ssw0rd123', safe='')
    db2_host = os.environ.get('DB2_HOST', 'localhost')
    con_db2 = f'ibm_db_sa://db2inst1:{db2_password_escaped}@{db2_host}:50000/abc_db'
    
    jdbc_url = f'jdbc:db2://{db2_host}:50000/abc_db'
    db2_properties = {
        'user': 'db2inst1',
        'password': 'P@ssw0rd123',
        'driver': 'com.ibm.db2.jcc.DB2Driver'
    }

    try:
        engine = create_engine(con_db2)
        with engine.begin() as conn:
            if not inspect(engine).has_table('channel_segment_mart'):
                print('Table channel_segment_mart does not exist. Creating table')
                with open(db2_table_dir + '/schema.sql', 'r') as f:
                    schema_sql = f.read()
                conn.execute(text(schema_sql))
                print('Table channel_segment_mart created successfully')
            else: 
                delete_txn = f'DELETE FROM channel_segment_mart WHERE run_date = \'{run_date}\''
                conn.execute(text(delete_txn))
                print(f'Delete existing records for run_date {run_date} completed')

        df_mart.write.jdbc(
            url=jdbc_url, 
            table="channel_segment_mart", 
            mode="append", 
            properties=db2_properties
        )
        print('Data upserted to DB2 via JDBC successfully')

    except Exception as e:
        print(f'Error upserting data to DB2: {e}')
        raise

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument(
        '--run_date', 
        type=str, 
        required=True, 
        help='YYYY-MM-DD format'
    )
    args = parser.parse_args()
    run_pipeline(args.run_date) #2025-02-03