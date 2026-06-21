from sqlalchemy import create_engine, text
import urllib
db2_password_escaped = urllib.parse.quote('P@ssw0rd123', safe='')
engine = create_engine(f'ibm_db_sa://db2inst1:{db2_password_escaped}@localhost:50000/abc_db')
with engine.begin() as conn:
    try:
        conn.execute(text('DROP TABLE "channel_segment_mart"'))
        print('Table dropped successfully!')
    except Exception as e:
        print('Error dropping table:', e)
