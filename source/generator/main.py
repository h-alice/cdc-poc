import time
import random
import pymysql
import psycopg2
import os

def get_mysql_connection():
    return pymysql.connect(
        host='mysql',
        user='root',
        password='mysql_root_password',
        database='source_db_mysql'
    )

def get_postgres_connection():
    return psycopg2.connect(
        host='postgres',
        user='postgres',
        password='postgres_password',
        dbname='postgres'
    )

def main():
    print("Waiting for databases to initialize...")
    time.sleep(20) # Wait for startup

    while True:
        try:
            # Insert into MySQL
            conn_mysql = get_mysql_connection()
            with conn_mysql.cursor() as cursor:
                val = random.randint(1, 1000)
                cursor.execute("INSERT INTO test_data (name, value) VALUES (%s, %s)", (f'item_{val}', val))
                conn_mysql.commit()
                print(f"Inserted into MySQL: item_{val}")
            conn_mysql.close()

            # Insert into Postgres
            conn_pg = get_postgres_connection()
            with conn_pg.cursor() as cursor:
                val = random.randint(1, 1000)
                cursor.execute("INSERT INTO test_data (name, value) VALUES (%s, %s)", (f'item_{val}', val))
                conn_pg.commit()
                print(f"Inserted into Postgres: item_{val}")
            conn_pg.close()

        except Exception as e:
            print(f"Error inserting data: {e}")
        
        time.sleep(5)

if __name__ == "__main__":
    main()
