from __future__ import annotations

import psycopg2

# ======= Conexao com Postgres =======
PG_HOST = "localhost"
PG_PORT = 5432
PG_DB = "Convergencia"
PG_USER = "postgres"
PG_PASS = "admin"
# ====================================

TABLE_CANDIDATES = [
    "convergencia.eventos_consulta_openplot",
    "convergencia.evento_consulta_openplot",
    "convergencia.eventos",
]


def main() -> None:
    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASS,
    )
    conn.autocommit = False

    try:
        with conn.cursor() as cur:
            existing_tables: list[str] = []
            for table_name in TABLE_CANDIDATES:
                cur.execute("SELECT to_regclass(%s);", (table_name,))
                if cur.fetchone()[0] is not None:
                    existing_tables.append(table_name)

            if "convergencia.eventos" not in existing_tables:
                raise RuntimeError("Tabela convergencia.eventos nao encontrada.")

            qualified_tables = ", ".join(existing_tables)
            cur.execute(f"TRUNCATE TABLE {qualified_tables} RESTART IDENTITY;")

        conn.commit()
        print(f"OK: tabelas limpas: {qualified_tables}")
        print("event_id volta a iniciar em 1 na proxima carga porque convergencia.eventos ficou vazia.")
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()