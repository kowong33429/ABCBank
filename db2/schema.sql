CREATE TABLE channel_segment_mart (
    channel             VARCHAR(50) NOT NULL,      
    segment             VARCHAR(50) NOT NULL,     
    avg_amount          DECIMAL(20, 2),  
    total_amount        DECIMAL(20, 2), 
    total_transactions  INTEGER, 
    total_customers     INTEGER,       
    max_deposit         DECIMAL(20, 2),  
    max_withdraw        DECIMAL(20, 2),  
    min_deposit         DECIMAL(20, 2),
    min_withdraw        DECIMAL(20, 2), 
    run_date            DATE NOT NULL,             
    
    PRIMARY KEY (channel, segment, run_date)
);