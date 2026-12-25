# Лабораторная работа №10. Тестирование S3 и SQS

## Запуск

Запустите Docker Desktop. В окружении Python 3.11 выполните

```bash
python -m pip install -r requirements.txt
python start_localstack.py
docker ps
python cloud_client.py
python cloud_pipeline.py
python run_cloud_system.py
python -m pytest tests/ -v
docker compose down
```

В S3 программа загружает CSV с 50 записями. После обработки в processed-data-bucket сохраняются таблица сотрудников и сводка по отделам в stats/department_stats.csv.

В SQS поступают два сообщения. RAW_DATA_UPLOADED подтверждает загрузку исходного файла, DATA_PROCESSED — сохранение результатов. После чтения программа удаляет сообщения из очереди.

Монитор отдельно проверяет появление новых файлов. Для каждого нового файла он отправляет NEW_S3_FILE в свою очередь.

## Проверка и устранение ошибок

Семь тестов в tests/ работают с LocalStack. Ещё шесть тестов можно запустить без Docker командой `python -m pytest checks/ -v`. В них ответы S3 и SQS задаются в коде.

Если контейнер запущен, но сервисы ещё не готовы, start_localstack.py проверяет их состояние через /_localstack/health. При конфликте порта 4566 проверьте список контейнеров командой `docker ps`. Журнал запуска доступен через `docker compose logs localstack`.
