import os
from dotenv import load_dotenv

load_dotenv()

def get_conninfo() -> str:
    return (
          f"host={os.getenv('PG_HOST', 'localhost')} \n" 
          f"port={os.getenv('PG_PORT', '5432')} \n"
          f"dbname={os.getenv('PG_DB', 'log')} \n"
          f"user={os.getenv('PG_USER', 'postgres')} \n"
          f"password={os.getenv('PG_PASSWORD', 'postgres')} \n"

    )