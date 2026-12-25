"""Дополнительная проверка без Docker: Stubber и mock. Не заменяет LocalStack."""
from io import BytesIO
from unittest.mock import Mock
import pandas as pd
from botocore.stub import Stubber, ANY
from botocore.response import StreamingBody
from cloud_client import CloudDataClient
from cloud_pipeline import CloudDataPipeline
from cloud_monitor import CloudMonitor


def test_s3_api():
    client = CloudDataClient()
    df = pd.DataFrame({'id': [1, 2], 'name': ['A', 'B']})
    raw = df.to_csv(index=False).encode()
    with Stubber(client.s3_client) as stub:
        stub.add_response('create_bucket', {}, {'Bucket': 'test-bucket'})
        stub.add_response('put_object', {}, {'Bucket': 'test-bucket', 'Key': 'test.csv', 'Body': raw})
        stub.add_response('list_objects_v2', {'Contents': [{'Key': 'test.csv'}]}, {'Bucket': 'test-bucket'})
        stub.add_response('get_object', {'Body': StreamingBody(BytesIO(raw), len(raw))}, {'Bucket': 'test-bucket', 'Key': 'test.csv'})
        assert client.create_bucket('test-bucket')
        assert client.upload_csv_to_s3(df, 'test-bucket', 'test.csv')
        assert client.list_bucket_files('test-bucket') == ['test.csv']
        pd.testing.assert_frame_equal(df, client.download_csv_from_s3('test-bucket', 'test.csv'))
        stub.assert_no_pending_responses()


def test_sqs_api():
    client = CloudDataClient()
    url = 'http://localhost:4566/000000000000/test-queue'
    with Stubber(client.sqs_client) as stub:
        stub.add_response('create_queue', {'QueueUrl': url}, {'QueueName': 'test-queue'})
        stub.add_response('send_message', {'MessageId': 'id'}, {'QueueUrl': url, 'MessageBody': '{"test": 1}'})
        stub.add_response('receive_message', {'Messages': [{'Body': '{"test": 1}', 'ReceiptHandle': 'handle'}]}, {'QueueUrl': url, 'MaxNumberOfMessages': 10, 'WaitTimeSeconds': 2})
        stub.add_response('delete_message', {}, {'QueueUrl': url, 'ReceiptHandle': 'handle'})
        assert client.create_queue('test-queue') == url
        assert client.send_message(url, {'test': 1}) == 'id'
        assert client.receive_messages(url) == [{'body': {'test': 1}, 'receipt_handle': 'handle'}]
        assert client.delete_message(url, 'handle')
        stub.assert_no_pending_responses()


def test_api_errors():
    client = CloudDataClient()
    with Stubber(client.s3_client) as s3, Stubber(client.sqs_client) as sqs:
        s3.add_client_error('get_object', service_error_code='NoSuchKey', expected_params={'Bucket': 'test-bucket', 'Key': 'missing.csv'})
        sqs.add_client_error('send_message', service_error_code='QueueDoesNotExist', expected_params={'QueueUrl': 'missing', 'MessageBody': '{}'})
        assert client.download_csv_from_s3('test-bucket', 'missing.csv') is None
        assert client.send_message('missing', {}) is None
        s3.assert_no_pending_responses()
        sqs.assert_no_pending_responses()


def test_generation_and_processing():
    client = Mock()
    pipeline = CloudDataPipeline(client=client)
    generated = pipeline.generate_sample_data(50)
    assert len(generated) == 50 and generated.salary.between(30000, 100000).all()
    source = pd.DataFrame({'name': [' A ', 'B', 'C', 'D'], 'department': ['IT'] * 4,
        'salary': [49999, 50000, 79999, 80000], 'join_date': ['2020-01-01'] * 4,
        'performance_score': [2, 4, 3, 5]})
    client.download_csv_from_s3.return_value = source
    assert pipeline.upload_raw_data(source, 'in.csv')
    assert pipeline.process_data('in.csv', 'out.csv')
    output = client.upload_csv_to_s3.call_args_list[1].args[0]
    stats = client.upload_csv_to_s3.call_args_list[2].args[0]
    assert output.salary_category.tolist() == ['Low', 'Medium', 'Medium', 'High']
    assert output.name.tolist() == ['A', 'B', 'C', 'D']
    assert output.experience_years.tolist() == [4] * 4
    assert stats.iloc[0].to_dict() == {'department': 'IT', 'avg_salary': 65000.0 - 0.5, 'min_salary': 49999, 'max_salary': 80000, 'avg_performance': 3.5}
    assert [call.args[1]['event_type'] for call in client.send_message.call_args_list] == ['RAW_DATA_UPLOADED', 'DATA_PROCESSED']


def test_pipeline_failure():
    client = Mock()
    pipeline = CloudDataPipeline(client=client)
    client.download_csv_from_s3.return_value = None
    assert not pipeline.process_data('missing.csv', 'output.csv')
    client.upload_csv_to_s3.assert_not_called()
    client.send_message.assert_not_called()


def test_monitor():
    client = Mock()
    client.list_bucket_files.return_value = ['raw/test.csv']
    client.receive_messages.return_value = [{'body': {'event_type': 'NEW_S3_FILE', 'filename': 'raw/test.csv'}, 'receipt_handle': 'h'}]
    monitor = CloudMonitor(client=client)
    monitor.check_s3_once('bucket', 'queue')
    monitor.check_s3_once('bucket', 'queue')
    monitor.check_sqs_once('queue')
    assert monitor.metrics['s3_operations'] == 2
    assert monitor.metrics['sqs_messages_sent'] == 1
    assert monitor.metrics['sqs_messages_received'] == 1
    client.send_message.assert_called_once()
    client.list_bucket_files.side_effect = RuntimeError('S3 unavailable')
    monitor.check_s3_once('bucket', 'queue')
    assert monitor.metrics['errors'] == 1
