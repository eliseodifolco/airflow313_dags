import pendulum
from airflow.decorators import dag, task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook


@dag(
    dag_id="a01_prod_dag_manual_adjustments",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["audimex", "manual", "adjustment"],
)
def a01_prod_dag_manual_adjustments():

    @task
    def apply_adjustment():
        """
        Performs required post-import source-table adjustments.
        """
        hook = SnowflakeHook(snowflake_conn_id="Snowflake_Key_Pair_Connection")
        conn = hook.get_conn()
        cursor = conn.cursor()

        # Set context
        cursor.execute("USE WAREHOUSE IA")
        cursor.execute("USE ROLE IA_PIPE_ADMIN")
        cursor.execute("USE DATABASE IA")
        cursor.execute("USE SCHEMA AUDIMEX_SOURCE")

        # Execute adjustment
        cursor.execute("""
            UPDATE WAL_STATE_LOG
            SET CHANGE_DATE = '2023-05-15'
            WHERE ID = 109612
        """)

        # Keep one procedure definition per sort order for the audit-manual tree.
        cursor.execute("""
            DELETE FROM ABSTRACT_GUIDELINE AS target
            USING ABSTRACT_GUIDELINE AS newer
            WHERE target.SORT_ORDER = newer.SORT_ORDER
              AND target.SORT_ORDER IS NOT NULL
              AND target.ID < newer.ID
        """)

        # Keep only the latest audit-universe entity (highest ID) per sort order,
        # so joins on CC_SORT_ORDER match a single entity.
        cursor.execute("""
            DELETE FROM AUDIT_UNIVERSE AS target
            USING AUDIT_UNIVERSE AS newer
            WHERE target.CC_SORT_ORDER = newer.CC_SORT_ORDER
              AND target.CC_SORT_ORDER IS NOT NULL
              AND target.ID < newer.ID
        """)
        print(f"AUDIT_UNIVERSE duplicates removed: {cursor.rowcount}")

        cursor.close()
        print("Manual adjustment applied.")

    apply_adjustment()


dag = a01_prod_dag_manual_adjustments()
