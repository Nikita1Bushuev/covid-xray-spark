# Система анализа медицинских снимков COVID-19 на Apache Spark

Воспроизводимый ETL- и аналитический пайплайн на PySpark и Spark SQL для обработки метаданных рентгеновских снимков и КТ пациентов с COVID-19 и другими лёгочными патологиями.

Источник данных: `metadata.csv` из открытого репозитория [ieee8023/covid-chestxray-dataset](https://github.com/ieee8023/covid-chestxray-dataset) (950 исходных записей, 30 столбцов).


## Структура проекта

```text
covid-xray-spark/
├── data/
│   └── metadata.csv                        # Исходные метаданные (950 строк)
├── output/
│   ├── xray_enriched.parquet/              # Обогащённый датасет (668 строк, партиционирован по диагнозу)
│   ├── covid_high_risk_50plus.parquet/     # Витрина группы риска: COVID-19, 50+, X-Ray (317 строк)
│   └── charts/
│       ├── 01_diagnosis_pie.png            # Распределение диагнозов
│       ├── 02_age_groups_bar.png           # Распределение по возрастным группам
│       ├── 03_time_trends.png              # Динамика исследований по годам и месяцам
│       └── 04_view_diagnosis_heatmap.png   # Heatmap: проекции снимков vs диагнозы
├── analysis.ipynb                          # Основной ноутбук со всеми этапами анализа
├── presentation.pdf                        # Итоговая презентация (3 слайда)
├── requirements.txt                        # Зависимости Python
└── README.md                               # Документация проекта

```

## Технологический стек
- Язык и среда: Python 3.11 (Conda), Jupyter Notebook (VS Code)

- Обработка данных: Apache Spark 3.5.5 (PySpark DataFrame API, Spark SQL, UDF)

- Хранение данных: Apache Parquet (колоночный формат, сжатие Snappy, партиционирование)

- Визуализация: matplotlib, seaborn, pandas, numpy

- Системные требования: Java 8 / 11 (JDK); для Windows - Hadoop 3.3.6 (winutils.exe и hadoop.dll)

## Установка и запуск

1. Создание окружения (Conda) (для PySpark 3.5.5 рекомендуется Python 3.11 (на Python 3.12+ на Windows возможны сбои сериализации воркеров EOFException)).

```powershell
conda create -n covid-spark python=3.11 -y
conda activate covid-spark
pip install -r requirements.txt
python -m ipykernel install --user --name=covid-spark --display-name "Python 3.11 (covid-spark)"
```
2. Настройка Hadoop для записи Parquet на Windows

Скачайте winutils.exe и hadoop.dll (Hadoop 3.3.6) в C:\hadoop\bin:

```powershell
New-Item -ItemType Directory -Force -Path "C:\hadoop\bin"
Invoke-WebRequest -Uri "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/winutils.exe" -OutFile "C:\hadoop\bin\winutils.exe"
Invoke-WebRequest -Uri "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/hadoop.dll" -OutFile "C:\hadoop\bin\hadoop.dll"
```
Переменные `HADOOP_HOME`, `PATH`, `PYSPARK_PYTHON` и `PYSPARK_DRIVER_PYTHON` выставляются автоматически в первой ячейке analysis.ipynb.

3. Загрузка данных и выполнение ноутбука

Поместите `metadata.csv` в папку data/ (или скачайте напрямую):

```powershell
New-Item -ItemType Directory -Force -Path "data"
Invoke-WebRequest -Uri "https://raw.githubusercontent.com/ieee8023/covid-chestxray-dataset/master/metadata.csv" -OutFile "data\metadata.csv"
```

Откройте analysis.ipynb, выберите ядро Python 3.11 (covid-spark) и выполните все ячейки (Run All).

## Этапы реализации пайплайна

1. **Инициализация среды:** настройка `SparkSession` (`local[*]`), проверка схемы и базовых операций.
2. **Аудит качества данных:** подсчёт пропусков по всем 30 полям, выявление скрытых пропусков (`todo`, `Unknown`), лишнего столбца `_c29`, 6+ несовместимых форматов дат, смешения рентген- и КТ-проекций (`Axial`, `Coronal`) и 282 дубликатов по целевым полям.
3. **Предобработка и очистка:**
   - дедупликация по 6 целевым полям (`patientid`, `age`, `sex`, `finding`, `view`, `date`): **950 → 668** записей;
   - заполнение пропусков: `age` - медианой (**54**), категориальные поля - модой (`sex = M`, `view = PA`, скрытые диагнозы → `COVID-19`);
   - унификация 25 иерархических диагнозов через UDF `unify_finding` в 4 группы (`COVID-19`, `Pneumonia`, `Normal`, `Other`);
   - нормализация разнородных дат через UDF `parse_date_udf` с разделением `study_year` (461 запись) и `year_month` / `study_date` (102 записи).
4. **SQL-аналитика (5 запросов на кэшированном представлении `xray_metadata`):**
   - базовая статистика и возрастной профиль по диагнозам;
   - распределение по полу внутри диагнозов;
   - топ-3 самых старших уникальных пациента в каждой группе (`CTE` + `ROW_NUMBER()`);
   - временные тренды по годам (2003-2020) и месяцам (`LAG()`);
   - кросс-анализ проекций снимков (`view`) и диагнозов.
5. **Обработка в PySpark и сохранение в Parquet:**
   - категоризация возраста через UDF `categorize_age` (`18-30`, `31-50`, `51-65`, `65+`);
   - фильтрация витрины группы повышенного риска (`COVID-19`, `age >= 50`, только X-Ray без `Axial`/`Coronal`) — **317 записей**;
   - запись в `output/xray_enriched.parquet` с партиционированием по `finding_clean` и `output/covid_high_risk_50plus.parquet` через `coalesce(1)`.
6. **Визуализация:** агрегация в Spark, конвертация итоговых таблиц через `.toPandas()` и сохранение 4 графиков (`300 dpi`) в `output/charts/`.

---

## Ключевые аналитические выводы

| Показатель | Результат |
| :--- | :--- |
| **Объём очищенной выборки** | 668 уникальных записей (удалено 282 дубликата из 950) |
| **Доминирующий диагноз** | **COVID-19 - 69.61%** (465), далее Pneumonia - 24.85% (166), Normal - 2.99% (20), Other - 2.54% (17) |
| **Возрастной профиль COVID-19** | Средний возраст **55.5 лет**, медиана **54 года** (vs 49.9 при Pneumonia); пациенты **50+ составляют 74.6%** (347 из 465), пиковая группа - **51–65 лет** (219 случаев) |
| **Гендерное распределение** | Мужчины составляют **70.97%** случаев COVID-19 (средний возраст женщин выше: 56.9 vs 54.9 лет) |
| **Временная динамика** | Всплеск в **2020 г. до 387 исследований (96.90% COVID-19)**; помесячные пики - январь (30) и март 2020 г. (36) |
| **Проекции снимков** | Лидирует **PA** (166 COVID-19); в **AP Supine** доля COVID-19 достигает **86.82%**, в КТ (`Axial`/`Coronal`) - **93.6–100%**; боковая **L** преобладает при Pneumonia (**55.71%**) |

---

## Масштабирование и развитие

При росте объёмов данных в промышленной среде текущий код масштабируется без изменения бизнес-логики: переключение с `local[*]` на кластер **YARN / Kubernetes**, оркестрация регулярных запусков через **Apache Airflow**, валидация схемы на входе (ISO 8601 для дат, единый справочник диагнозов) и использование подготовленных Parquet-витрин в **Spark MLlib**.
