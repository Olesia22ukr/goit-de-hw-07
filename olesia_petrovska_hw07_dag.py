import random
import time
from datetime import datetime

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.utils.trigger_rule import TriggerRule

# Налаштування
CONNECTION_ID = "goit_mysql_db_olesia_petrovska"          # моє з'єднання з MySQL
TABLE_NAME = "neo_data.olesia_petrovska_medal_counts"    # моя таблиця для результатів
SOURCE_TABLE = "olympic_dataset.athlete_event_results"   # таблиця з олімпійськими даними


# Крок 2. Випадково обираємо медаль
def pick_medal():
    medal = random.choice(["Bronze", "Silver", "Gold"])
    print(f"Обрано медаль: {medal}")
    return medal  # значення автоматично потрапляє в XCom


# Крок 3. Розгалуження: дивимось, яку медаль обрали, і повертаємо id потрібного завдання
def choose_branch(ti):
    medal = ti.xcom_pull(task_ids="pick_medal")
    return f"calc_{medal}"


# Крок 5. Затримка (кількість секунд задається під час запуску DAG)
def delay(**context):
    seconds = int(context["params"]["delay_seconds"])
    print(f"Затримка {seconds} секунд...")
    time.sleep(seconds)


with DAG(
    dag_id="olesia_petrovska_hw07_medals",
    start_date=datetime(2024, 1, 1),
    schedule=None,          # запускаємо лише вручну
    catchup=False,
    tags=["olesia_petrovska"],
    params={
        "delay_seconds": Param(5, type="integer", description="Затримка перед сенсором, секунд"),
    },
) as dag:

    # Крок 1. Створюємо таблицю (якщо її ще немає)
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id=CONNECTION_ID,
        sql=f"""
            CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
                id INT AUTO_INCREMENT PRIMARY KEY,
                medal_type VARCHAR(10),
                count INT,
                created_at DATETIME
            );
        """,
    )

    # Крок 2. Обираємо медаль
    pick_medal_task = PythonOperator(
        task_id="pick_medal",
        python_callable=pick_medal,
    )

    # Крок 3. Розгалуження
    choose_branch_task = BranchPythonOperator(
        task_id="choose_branch",
        python_callable=choose_branch,
    )

    # Крок 4. Три завдання: рахуємо медалі певного типу і записуємо результат у таблицю
    calc_bronze = SQLExecuteQueryOperator(
        task_id="calc_Bronze",
        conn_id=CONNECTION_ID,
        sql=f"""
            INSERT INTO {TABLE_NAME} (medal_type, count, created_at)
            SELECT 'Bronze', COUNT(*), NOW()
            FROM {SOURCE_TABLE}
            WHERE medal = 'Bronze';
        """,
    )

    calc_silver = SQLExecuteQueryOperator(
        task_id="calc_Silver",
        conn_id=CONNECTION_ID,
        sql=f"""
            INSERT INTO {TABLE_NAME} (medal_type, count, created_at)
            SELECT 'Silver', COUNT(*), NOW()
            FROM {SOURCE_TABLE}
            WHERE medal = 'Silver';
        """,
    )

    calc_gold = SQLExecuteQueryOperator(
        task_id="calc_Gold",
        conn_id=CONNECTION_ID,
        sql=f"""
            INSERT INTO {TABLE_NAME} (medal_type, count, created_at)
            SELECT 'Gold', COUNT(*), NOW()
            FROM {SOURCE_TABLE}
            WHERE medal = 'Gold';
        """,
    )

    # Крок 5. Затримка: запускається, якщо хоча б одне з трьох завдань успішне
    delay_task = PythonOperator(
        task_id="delay",
        python_callable=delay,
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # Крок 6. Сенсор: чи найновіший запис не старший за 30 секунд
    check_for_correctness = SqlSensor(
        task_id="check_for_correctness",
        conn_id=CONNECTION_ID,
        sql=f"""
            SELECT TIMESTAMPDIFF(SECOND, MAX(created_at), NOW()) <= 30
            FROM {TABLE_NAME};
        """,
        mode="poke",
        poke_interval=5,   # перевіряє кожні 5 секунд
        timeout=6,         # якщо умова не виконалась за 6 секунд, сенсор падає
    )

    # Порядок виконання
    create_table >> pick_medal_task >> choose_branch_task
    choose_branch_task >> [calc_bronze, calc_silver, calc_gold]
    [calc_bronze, calc_silver, calc_gold] >> delay_task >> check_for_correctness
