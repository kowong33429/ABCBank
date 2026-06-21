-- Customers
CREATE TABLE customers (
    customer_id     VARCHAR(50) NOT NULL PRIMARY KEY,
    segment         VARCHAR(50),
    kyc_status      VARCHAR(50),
    rm_id           VARCHAR(50),
    join_date       DATE,
    province        VARCHAR(50),
    age_group       VARCHAR(50)  
);

-- Branches
CREATE TABLE branches (
    branch_id       VARCHAR(50) NOT NULL PRIMARY KEY,
    branch_name     VARCHAR(50),
    region          VARCHAR(50)
);

-- Accounts
CREATE TABLE accounts (
    account_id      VARCHAR(50) NOT NULL PRIMARY KEY,
    customer_id     VARCHAR(50) NOT NULL,
    account_type    VARCHAR(50),
    open_date       DATE,
    current_balance DECIMAL(20, 2),
    credit_limit    DECIMAL(20, 2),

    FOREIGN KEY (customer_id) REFERENCES customers(customer_id)
);

-- Transactions
CREATE TABLE transactions (
    txn_id          VARCHAR(50) NOT NULL PRIMARY KEY,
    account_id      VARCHAR(50) NOT NULL,
    txn_datetime    TIMESTAMP,   
    txn_date        DATE NOT NULL,
    txn_type        VARCHAR(50),
    amount          DECIMAL(20, 2),
    channel         VARCHAR(50),
    status          VARCHAR(50),
    ref_branch     VARCHAR(50),
    
    FOREIGN KEY (account_id) REFERENCES accounts(account_id),
    FOREIGN KEY (ref_branch) REFERENCES branches(branch_id)
);

-- Merged Transactions
CREATE TABLE merged_transactions (
    txn_id          VARCHAR(50) NOT NULL PRIMARY KEY,
    txn_datetime    TIMESTAMP,   
    txn_date        DATE NOT NULL,
    txn_type        VARCHAR(50),
    amount          DECIMAL(20, 2),
    channel         VARCHAR(50),
    status          VARCHAR(50),
    ref_branch      VARCHAR(50),
    is_high_value   BOOLEAN,
    year_month      VARCHAR(7),
    is_weekend      BOOLEAN,
    hour_bucket     VARCHAR(20),
    signed_amount   DECIMAL(20, 2),
    running_balance DECIMAL(20, 2),
    
    -- Account Info
    account_id      VARCHAR(50) NOT NULL,
    account_type    VARCHAR(50),
    open_date       DATE,
    current_balance DECIMAL(20, 2),
    credit_limit    DECIMAL(20, 2),
    
    -- Customer Info
    customer_id     VARCHAR(50) NOT NULL,
    segment         VARCHAR(50),
    kyc_status      VARCHAR(50),
    rm_id           VARCHAR(50),
    join_date       DATE,
    province        VARCHAR(50),
    age_group       VARCHAR(50),
    
    -- Branch Info
    branch_name     VARCHAR(50),
    region          VARCHAR(50)
);

-- Data Mart
CREATE TABLE channel_segment_mart (
    channel             VARCHAR(50) NOT NULL,      
    segment             VARCHAR(50) NOT NULL,     
    run_date            DATE NOT NULL,          
    avg_amount          DECIMAL(20, 2),  
    total_amount        DECIMAL(20, 2), 
    total_transactions  INTEGER, 
    total_customers     INTEGER,       
    max_deposit         DECIMAL(20, 2),  
    max_withdraw        DECIMAL(20, 2),  
    min_deposit         DECIMAL(20, 2),
    min_withdraw        DECIMAL(20, 2), 
    
    PRIMARY KEY (channel, segment, run_date)
);

-- BI View
CREATE VIEW bi AS
SELECT * FROM channel_segment_mart;