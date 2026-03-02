#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import pandas as pd
from sqlalchemy import create_engine

DB_HOST = "localhost"
DB_PORT = 5432
DB_NAME = "oscilografias_v0"
DB_USER = "postgres"
DB_PASS = "admin"

def get_pg_engine():
    return create_engine(
        "postgresql+psycopg2://",
        connect_args=dict(
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASS,
            passfile="NUL",  # evita .pgpass (Windows)
        ),
        pool_pre_ping=True,
        future=True,
    )

def main():
    engine = get_pg_engine()
    sql = """
        SELECT sub_id, ied_id, directory, stem, present
        FROM osci.analysis_osc_integras
        WHERE integrity_ok IS TRUE
        """

    with engine.connect() as conn:
        df = pd.read_sql(sql, conn)

    df.directory=df.directory + "\\" + df.stem

    print("\nTotal de linhas em osci_integra:", len(df))  # total de registros

    return(df)
if __name__ == "__main__":
    main()