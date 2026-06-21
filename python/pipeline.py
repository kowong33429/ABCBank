import argparse
import pandas as pd
import os
import numpy as np
from sqlalchemy import create_engine, inspect, text
import argparse
import urllib

#Docker volume mapping
#   - ./airflow/dags:/opt/airflow/dags
#   - ./python:/opt/airflow/python
#   - ./data:/opt/airflow/data

source_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'data')) #'../data/'
output_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'output')) #'../output/'
db2_table_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'db2')) #'../db2/'

def get_hour_bucket(hour):
    if 0 <= hour <= 5:
        return 'night'
    elif 6 <= hour <= 11:
        return 'morning'
    elif 12 <= hour <= 17:
        return 'afternoon'
    else:
        return 'evening'

def run_pipeline(run_date):

    try:
        df_accounts = pd.read_csv(source_dir + '/accounts.csv')
        df_branches = pd.read_csv(source_dir + '/branches.csv')
        df_customers = pd.read_csv(source_dir + '/customers.csv')
        df_txn = pd.read_csv(source_dir + '/transactions.csv')
        # df_txn = pd.read_csv(source_dir + '/transactions_june_2026.csv')
    except Exception as e:
        print(f'Error reading files: {e}')
        raise

    # get transaction only for run_date
    df_txn_daily = df_txn[df_txn['txn_date'] == run_date].copy()
    
    if df_txn_daily.empty:
        print(f'No transactions found for date: {run_date}')
        raise ValueError(f'No transactions found for date: {run_date}')

    print(f'Found {len(df_txn_daily)} transactions for {run_date}')
    
    ####reject transactions
    #FK is not null
    df_txn_daily['reject_reason'] = ''
    txn_null_fk = df_txn_daily['account_id'].isna() | df_txn_daily['ref_branch'].isna()
    df_txn_daily.loc[txn_null_fk, 'reject_reason'] = 'Null FK'

    #wrong business values
    txn_valid_type = df_txn_daily['txn_type'].isin(['transfer', 'deposit', 'withdrawal'])
    txn_valid_channel = df_txn_daily['channel'].isin(['mobile','atm', 'branch', 'internet'])
    txn_valid_status = df_txn_daily['status'].isin(['success', 'failed', 'pending'])
    df_txn_daily.loc[~txn_valid_type, 'reject_reason'] = 'Invalid txn_type'
    df_txn_daily.loc[~txn_valid_channel, 'reject_reason'] = 'Invalid channel'
    df_txn_daily.loc[~txn_valid_status, 'reject_reason'] = 'Invalid status'

    txn_bad_amount = df_txn_daily['amount'].isna() | (df_txn_daily['amount'] < 0)
    df_txn_daily.loc[txn_bad_amount, 'reject_reason'] = 'Amount < 0 or null'

    txn_rejected = df_txn_daily['reject_reason'] != ''
    df_rejected = df_txn_daily[txn_rejected].copy()
    df_clean_txn = df_txn_daily[~txn_rejected].copy()

    df_clean_txn = df_clean_txn.drop(columns=['reject_reason'])

    if not os.path.exists(output_dir):
        os.makedirs(output_dir)

    if not df_rejected.empty:
        df_rejected.to_csv(f'{output_dir}/rejected_{run_date}.csv', index=False)
        print(f'Rejected transactions saved to {output_dir}/rejected_{run_date}.csv')

    if df_clean_txn.empty:
        print('No valid transactions to process.')
        raise ValueError(f'No valid transactions found for date: {run_date}')

    ### Clean data
    #FK is not null
    df_clean_acc = df_accounts[df_accounts['account_id'].notna()].copy()
    df_clean_cust = df_customers[df_customers['customer_id'].notna()].copy()
    df_clean_branch = df_branches[df_branches['branch_id'].notna()].copy()

    #check datetime format
    df_clean_txn['txn_datetime'] = pd.to_datetime(df_clean_txn['txn_datetime'], errors='coerce').copy()
    df_clean_txn['txn_date'] = pd.to_datetime(df_clean_txn['txn_date'], errors='coerce').copy()
    df_clean_cust['join_date'] = pd.to_datetime(df_clean_cust['join_date'], errors='coerce').copy()
    df_clean_acc['open_date'] = pd.to_datetime(df_clean_acc['open_date'], errors='coerce').copy()

    #wrong business values
    df_clean_acc = df_clean_acc[(df_clean_acc['current_balance'] > 0) & (df_clean_acc['credit_limit'] > 0)].copy()

    df_clean_txn['txn_id'] = df_clean_txn['txn_id'].str.split('_').str[0] #T0009252_DUP
    # df_clean_txn['status'] = df_clean_txn['status'].replace({'SUCC': 'success'}) #SUCC -> success

    #drop duplicates 
    df_clean_txn = df_clean_txn.drop_duplicates()
    df_clean_cust = df_clean_cust.drop_duplicates()
    df_clean_acc = df_clean_acc.drop_duplicates()
    df_clean_branch = df_clean_branch.drop_duplicates()

    ###merge data
    df_merged = df_clean_txn.merge(df_clean_acc, on='account_id', how='left')
    df_merged = df_merged.merge(df_clean_cust, on='customer_id', how='left')
    df_merged = df_merged.merge(df_clean_branch, left_on='ref_branch', right_on='branch_id', how='left')

    #new columns
    df_merged['is_high_value'] = df_merged['amount'] >= 100000
    df_merged['year_month'] = df_merged['txn_date'].dt.strftime('%Y-%m')
    df_merged['is_weekend'] = df_merged['txn_datetime'].dt.dayofweek.isin([5, 6])
    df_merged['hour_bucket'] = df_merged['txn_datetime'].dt.hour.apply(get_hour_bucket)
    df_merged['signed_amount'] = np.where(
    (df_merged['txn_type'] == 'deposit') | (df_merged['txn_type'] == 'refund'),
    df_merged['amount'], 
    -df_merged['amount'])
    df_merged = df_merged.sort_values(by=['account_id','txn_datetime']).reset_index(drop=True)
    running_numeric = df_merged.groupby('account_id')['signed_amount'].cumsum()
    df_merged['running_balance'] = running_numeric.fillna(0).astype(float)
    print(df_merged.head())

    #data mart
    df_mart = df_merged.groupby(['channel', 'segment']).agg(
        avg_amount=('amount', 'mean'),
        total_amount=('amount', 'sum'),
        total_transactions=('txn_id','count'),
        total_customers=('customer_id','nunique'),
        max_deposit=('amount', lambda x: x[df_merged.loc[x.index, 'txn_type'] == 'deposit'].max()),
        max_withdraw=('amount', lambda x: x[df_merged.loc[x.index, 'txn_type'] == 'withdrawal'].max()),
        min_deposit=('amount', lambda x: x[df_merged.loc[x.index, 'txn_type'] == 'deposit'].min()),
        min_withdraw=('amount', lambda x: x[df_merged.loc[x.index, 'txn_type'] == 'withdrawal'].min()),
    ).reset_index()
    df_mart['run_date'] = run_date
    print(df_mart.head())

    #save to parquet
    if not os.path.exists(output_dir):
        os.makedirs(output_dir)
    try:
        df_mart.to_parquet(f'{output_dir}/clean_{run_date}.parquet', index=False)
        print(f'Data saved to {output_dir}/clean_{run_date}.parquet')
    except Exception as e:
        print(f'Error saving data to parquet: {e}')

    #Upsert DB2
    db2_password_escaped = urllib.parse.quote('P@ssw0rd123', safe='')
    
    # Use 'abc_bank_db2' instead of 'localhost' when running inside Docker (Airflow)
    # If running locally on Windows, change this back to 'localhost'
    db2_host = os.environ.get('DB2_HOST', 'abc_bank_db2')
    con_db2 = f'ibm_db_sa://db2inst1:{db2_password_escaped}@{db2_host}:50000/abc_db'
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
            df_mart.to_sql('channel_segment_mart', con=conn, if_exists='append', index=False)
            print('Data upserted to DB2 successfully')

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
