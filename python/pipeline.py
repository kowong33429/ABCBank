import argparse
import pandas as pd
import os
import numpy as np

def run_pipeline(run_date):

    try:
        df_accounts = pd.read_csv('data/accounts.csv')
        df_branches = pd.read_csv('data/branches.csv')
        df_customers = pd.read_csv('data/customers.csv')
        df_txn = pd.read_csv('data/transactions.csv')
    except FileNotFoundError as e:
        print(f"File not found: {e}")
        return

    # get transaction only for run_date
    df_txn_daily = df_txn[df_txn['txn_date'] == run_date].copy()
    
    if df_txn_daily.empty:
        print(f"No transactions found for date: {run_date}")
        return
        
    print(f"Found {len(df_txn_daily)} transactions for {run_date}")
    
    is_valid = (
        df_txn_daily['account_id'].notna() & 
        df_txn_daily['amount'].notna() & 
        (df_txn_daily['amount'] > 0) & 
        df_txn_daily['txn_type'].isin(['deposit', 'withdrawal', 'transfer'])
    )




    # Join Transactions with Accounts and Customers
    # This provides the necessary segment and account type for each transaction
    df_merged = df_txn_daily.merge(df_acc, on='account_id', how='left')
    df_merged = df_merged.merge(df_cust, on='customer_id', how='left')

    # Convert datetime column to pandas datetime object for time-based operations
    df_merged['txn_datetime'] = pd.to_datetime(df_merged['txn_datetime'])

    # --- Calculate Derived Columns ---

    # 1. is_high_value: True if amount >= 100,000 THB
    df_merged['is_high_value'] = df_merged['amount'] >= 100000

    # 2. year_month: format YYYY-MM
    df_merged['year_month'] = df_merged['txn_datetime'].dt.strftime('%Y-%m')

    # 3. is_weekend: True if Saturday (5) or Sunday (6)
    df_merged['is_weekend'] = df_merged['txn_datetime'].dt.dayofweek.isin([5, 6])

    # 4. hour_bucket: categorize into night/morning/afternoon/evening
    def get_hour_bucket(hour):
        if 0 <= hour < 6: return 'night'
        elif 6 <= hour < 12: return 'morning'
        elif 12 <= hour < 18: return 'afternoon'
        else: return 'evening'
    df_merged['hour_bucket'] = df_merged['txn_datetime'].dt.hour.apply(get_hour_bucket)

    # 5. signed_amount: deposit is positive (+), withdrawal/transfer is negative (-)
    df_merged['signed_amount'] = np.where(
        df_merged['txn_type'] == 'deposit', 
        df_merged['amount'], 
        -df_merged['amount']
    )

    # 6. running_balance: cumulative balance per account sorted by transaction time
    df_merged = df_merged.sort_values(by=['account_id', 'txn_datetime'])
    df_merged['running_balance'] = df_merged.groupby('account_id')['signed_amount'].cumsum()

    print("✅ Derived columns created successfully.")

    # ==========================================
    # 3. BUILD MART: Aggregate data for BI
    # ==========================================
    print("\n📊 [3/4] Building Data Mart (Aggregating)...")
    
    # Aggregate transaction amount and count grouped by channel and segment
    data_mart = df_merged.groupby(['channel', 'segment']).agg(
        total_amount=('amount', 'sum'),
        txn_count=('txn_id', 'count')
    ).reset_index()
    
    print("\n✨ Data Mart Preview (BI Report):")
    print(data_mart.to_markdown(index=False))

    # ==========================================
    # 4. SAVE OUTPUT: Save results as Parquet
    # ==========================================
    print("\n💾 [4/4] Saving output files...")
    os.makedirs("output", exist_ok=True)
    
    # Save the cleaned and enriched daily transactions
    clean_file_path = f"output/clean_{run_date}.parquet"
    df_merged.to_parquet(clean_file_path, index=False)
    
    # Save the daily aggregated Data Mart (preparation for DB2 loading)
    mart_file_path = f"output/mart_{run_date}.parquet"
    data_mart.to_parquet(mart_file_path, index=False)
    
    print(f"✅ Files successfully saved:\n - {clean_file_path}\n - {mart_file_path}")
    print("🎉 Pipeline completed successfully!")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_date", required=True, help="Run date in YYYY-MM-DD format")
    args = parser.parse_args()
    
    run_pipeline(args.run_date)
