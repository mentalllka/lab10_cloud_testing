"""Интеграционные тесты: настоящие HTTP-запросы к LocalStack."""
from uuid import uuid4
import time
import pandas as pd
import pytest
from cloud_client import CloudDataClient
from cloud_pipeline import CloudDataPipeline
from cloud_monitor import CloudMonitor
from start_localstack import start_localstack


@pytest.fixture(scope='session', autouse=True)
def localstack():
    if not start_localstack():
        pytest.fail('LocalStack недоступен. Запустите Docker Desktop и повторите тесты.')


@pytest.fixture
def client():
    return CloudDataClient()


@pytest.fixture
def resources(client):
    buckets, queues = [], []
    def bucket(name):
        buckets.append(name)
        assert client.create_bucket(name)
        return name
    def queue(name):
        url = client.create_queue(name)
        assert url
        queues.append(url)
        return url
    yield bucket, queue, buckets, queues
    for url in queues:
        client.sqs_client.delete_queue(QueueUrl=url)
    for name in buckets:
        for key in client.list_bucket_files(name, strict=True):
            client.s3_client.delete_object(Bucket=name, Key=key)
        client.s3_client.delete_bucket(Bucket=name)


@pytest.fixture
def pipeline(client, resources):
    suffix = '-' + uuid4().hex[:12]
    p = CloudDataPipeline(suffix=suffix, client=client)
    resources[2].extend([p.raw_bucket, p.processed_bucket])
    resources[3].append(p.notification_queue)
    return p


def sample():
    return pd.DataFrame({'employee_id': [1, 2, 3, 4], 'name': [' A ', 'B', 'C', 'D'],
        'department': ['IT', 'IT', 'HR', 'HR'], 'salary': [49999, 50000, 79999, 80000],
        'join_date': ['2020-01-01', '2021-01-01', '2022-01-01', '2023-01-01'],
        'performance_score': [2.0, 4.0, 3.0, 5.0]})


def collect(client, queue, expected):
    result = []
    deadline = time.monotonic() + 10
    while len(result) < expected and time.monotonic() < deadline:
        result.extend(client.receive_messages(queue, wait_seconds=1, strict=True))
    return result


class TestCloudPipeline:
    def test_s3_operations(self, client, resources):
        bucket = resources[0]('test-s3-' + uuid4().hex[:12])
        data = pd.DataFrame({'id': [1, 2, 3], 'name': ['Test1', 'Test2', 'Test3']})
        assert client.upload_csv_to_s3(data, bucket, 'test.csv')
        assert 'test.csv' in client.list_bucket_files(bucket, strict=True)
        pd.testing.assert_frame_equal(data, client.download_csv_from_s3(bucket, 'test.csv'))

    def test_sqs_operations(self, client, resources):
        queue = resources[1]('test-sqs-' + uuid4().hex[:12])
        body = {'test': 'data', 'value': 123}
        assert client.send_message(queue, body)
        messages = collect(client, queue, 1)
        assert len(messages) == 1 and messages[0]['body'] == body
        assert client.delete_message(queue, messages[0]['receipt_handle'])
        assert client.receive_messages(queue, strict=True) == []
        attributes = client.sqs_client.get_queue_attributes(QueueUrl=queue, AttributeNames=['All'])['Attributes']
        assert int(attributes['ApproximateNumberOfMessages']) == 0
        assert int(attributes['ApproximateNumberOfMessagesNotVisible']) == 0

    def test_data_generation(self, pipeline):
        data = pipeline.generate_sample_data(10)
        assert len(data) == 10
        assert list(data.columns) == ['employee_id', 'name', 'department', 'salary', 'join_date', 'performance_score']
        assert data['employee_id'].is_unique
        assert data['salary'].between(30000, 100000).all()
        assert data['performance_score'].between(1, 5).all()

    def test_data_processing(self, client, pipeline):
        assert pipeline.upload_raw_data(sample(), 'input.csv')
        assert pipeline.process_data('input.csv', 'output.csv')
        output = client.download_csv_from_s3(pipeline.processed_bucket, 'processed/output.csv')
        assert list(output['salary_category']) == ['Low', 'Medium', 'Medium', 'High']
        assert list(output['experience_years']) == [4, 3, 2, 1]
        assert list(output['name']) == ['A', 'B', 'C', 'D']
        stats = client.download_csv_from_s3(pipeline.processed_bucket, 'stats/department_stats.csv').set_index('department')
        assert stats.loc['IT'].to_dict() == {'avg_salary': 49999.5, 'min_salary': 49999, 'max_salary': 50000, 'avg_performance': 3.0}
        assert stats.loc['HR', 'avg_salary'] == 79999.5
        messages = collect(client, pipeline.notification_queue, 2)
        assert len(messages) == 2
        assert {m['body']['event_type'] for m in messages} == {'RAW_DATA_UPLOADED', 'DATA_PROCESSED'}
        assert all(m['body']['record_count'] == 4 for m in messages)

    def test_pipeline_integration(self, client, pipeline):
        raw, output = pipeline.run_full_pipeline()
        assert f'raw/{raw}' in client.list_bucket_files(pipeline.raw_bucket, strict=True)
        assert f'processed/{output}' in client.list_bucket_files(pipeline.processed_bucket, strict=True)
        assert 'stats/department_stats.csv' in client.list_bucket_files(pipeline.processed_bucket, strict=True)
        assert len(client.download_csv_from_s3(pipeline.processed_bucket, f'processed/{output}')) == 50
        assert client.receive_messages(pipeline.notification_queue, strict=True) == []

    def test_error_handling(self, client, pipeline):
        assert client.download_csv_from_s3(pipeline.raw_bucket, 'missing.csv') is None
        assert client.download_csv_from_s3('missing-' + uuid4().hex, 'missing.csv') is None
        missing_queue = pipeline.notification_queue.rsplit('/', 1)[0] + '/missing-' + uuid4().hex
        assert client.send_message(missing_queue, {'test': 'data'}) is None
        assert not pipeline.process_data('missing.csv', 'output.csv')

    def test_monitoring(self, client, pipeline, resources, capsys):
        queue = resources[1]('test-monitor-' + uuid4().hex[:12])
        monitor = CloudMonitor(client=client)
        assert client.upload_csv_to_s3(sample(), pipeline.raw_bucket, 'raw/monitor.csv')
        monitor.check_s3_once(pipeline.raw_bucket, queue)
        monitor.check_s3_once(pipeline.raw_bucket, queue)
        monitor.check_sqs_once(queue, wait_seconds=2)
        assert monitor.metrics['s3_operations'] == 2
        assert monitor.metrics['sqs_messages_sent'] == 1
        assert monitor.metrics['sqs_messages_received'] == 1
        assert monitor.metrics['errors'] == 0
        assert 'АЛЕРТ: обнаружен новый файл raw/monitor.csv' in capsys.readouterr().out
        assert client.receive_messages(queue, strict=True) == []
        monitor.check_s3_once('missing-' + uuid4().hex, queue)
        assert monitor.metrics['errors'] == 1
