# ДЗ 7. Apache Airflow

Виконала: Петровська Олеся Сергіївна

DAG `olesia_petrovska_hw07_medals`:
1. створює таблицю `neo_data.olesia_petrovska_medal_counts`;
2. випадково обирає медаль (Bronze / Silver / Gold);
3. через BranchPythonOperator запускає одне з трьох завдань, яке рахує кількість записів з цією медаллю в `olympic_dataset.athlete_event_results` і записує результат у таблицю;
4. робить затримку (параметр запуску `delay_seconds`);
5. SqlSensor перевіряє, чи найновіший запис не старший за 30 секунд.

Airflow 2.5.0 запускався локально в Docker (docker-compose від ментора).
Запуск з `delay_seconds = 5` завершився успішно, з `delay_seconds = 35` сенсор впав по таймауту.

Файли:
- `olesia_petrovska_hw07_dag.py` - код DAG
- `ДЗ7_Петровська_Олеся_Сергіївна.docx` - звіт
- `hw7_01 … hw7_08` - скріншоти
