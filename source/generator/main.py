import time
import random
import pymysql
import psycopg2
import os
import logging
import sys

# Colorful logger (test)
class HaliceLogger(logging.Formatter):
    grey = "\x1b[38;21m"
    green = "\x1b[32;21m"
    yellow = "\x1b[33;21m"
    red = "\x1b[31;21m"
    bold_red = "\x1b[31;1m"
    reset = "\x1b[0m"

    def format(self, record):
        if record.levelno == logging.DEBUG:
            color = self.grey
        elif record.levelno == logging.INFO:
            color = self.green
        elif record.levelno == logging.WARNING:
            color = self.yellow
        elif record.levelno == logging.ERROR:
            color = self.red
        elif record.levelno == logging.CRITICAL:
            color = self.bold_red
        else:
            color = self.grey
        
        record.levelprefix = f"{color}{record.levelname}:{self.reset}"
        return super().format(record)

# Setup logger
logger = logging.getLogger("generator")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(HaliceLogger("%(levelprefix)s %(message)s"))
logger.addHandler(handler)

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
    logger.info("Waiting for databases to initialize...")
    time.sleep(20) # Wait for startup

    while True:
        try:
            # Insert into MySQL
            conn_mysql = get_mysql_connection()
            with conn_mysql.cursor() as cursor:
                val = random.randint(1, 1000)
                cursor.execute("INSERT INTO test_data (name, value) VALUES (%s, %s)", (f'item_{val}', val))
                conn_mysql.commit()
                logger.info(f"Inserted into MySQL: item_{val}")
            conn_mysql.close()

            # Insert into Postgres
            conn_pg = get_postgres_connection()
            with conn_pg.cursor() as cursor:
                val = random.randint(1, 1000)
                cursor.execute("INSERT INTO test_data (name, value) VALUES (%s, %s)", (f'item_{val}', val))
                conn_pg.commit()
                logger.info(f"Inserted into Postgres: item_{val}")
            conn_pg.close()

        except Exception as e:
            logger.error(f"Error inserting data: {e}")
        
        time.sleep(5)

if __name__ == "__main__":
    main()
