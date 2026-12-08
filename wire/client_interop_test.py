"""Optional third-party client smoke tests; see wire/README.md."""
import argparse
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path

def stage(message):
    print(f'{time.strftime("%H:%M:%S")} {message}', flush=True)


@contextmanager
def broker(binary, port_settings, listener, workdir):
    with ExitStack() as reserved:
        ports = {}
        for name in port_settings:
            sock = reserved.enter_context(socket.socket())
            sock.bind(('127.0.0.1', 0))
            ports[name] = sock.getsockname()[1]
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(('FLOWMQ_', 'MQTT_'))}
    env.update({name: str(port) for name, port in ports.items()})
    if listener == 'FLOWMQ_KAFKA_PORT':
        env['FLOWMQ_KAFKA_ADVERTISED_HOST'] = '127.0.0.1'
    stage(f'starting {binary.name} on port {ports[listener]}')
    with subprocess.Popen([binary], env=env, cwd=workdir) as process:
        try:
            port = ports[listener]
            deadline = time.monotonic() + 5
            while process.poll() is None and time.monotonic() < deadline:
                try:
                    with socket.create_connection(('127.0.0.1', port), timeout=0.2):
                        break
                except OSError:
                    time.sleep(0.05)
            else:
                raise RuntimeError(f'{binary.name} failed to start')
            yield port
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def amqp(port):
    import pika
    stage(f'Pika {pika.__version__}: connecting')
    with pika.BlockingConnection(pika.ConnectionParameters('127.0.0.1', port)) as connection:
        stage('AMQP: declaring queue and binding')
        channel = connection.channel()
        queue = channel.queue_declare('', exclusive=True).method.queue
        channel.queue_bind('', 'amq.direct', routing_key='interop')
        stage('AMQP: enabling confirms and publishing')
        channel.confirm_delivery()
        payload = b'pika\0payload'
        channel.basic_publish('amq.direct', 'interop', payload, mandatory=True)
        stage('AMQP: get, requeue, get and acknowledge')
        delivery, _, received = channel.basic_get(queue, auto_ack=False)
        assert delivery and received == payload and not delivery.redelivered
        channel.basic_nack(delivery.delivery_tag, requeue=True)
        delivery, _, received = channel.basic_get(queue, auto_ack=False)
        assert delivery and delivery.redelivered and received == payload
        channel.basic_ack(delivery.delivery_tag)
        assert channel.basic_get(queue)[0] is None
    print(f'PASS Pika {pika.__version__}: confirm, get, requeue, ack', flush=True)


def kafka_round_trip(port):
    import confluent_kafka as kafka
    stage(f'librdkafka {kafka.libversion()[0]}: connecting and producing')
    settings = {'bootstrap.servers': f'127.0.0.1:{port}'}
    topic = 'interop'
    producer = kafka.Producer({**settings, 'message.timeout.ms': 10000})
    reports = []
    producer.produce(topic, key=b'key', value=b'kafka\0payload', partition=0,
                     on_delivery=lambda error, message: reports.append((error, message.offset())))
    assert producer.flush(12) == 0 and reports == [(None, 0)], reports
    stage('Kafka: assigning partition and fetching')
    consumer = kafka.Consumer({**settings, 'group.id': 'interop', 'enable.auto.commit': False})
    try:
        consumer.assign([kafka.TopicPartition(topic, 0, 0)])
        message = consumer.poll(10)
        assert message is not None, 'consumer timed out'
        assert message.error() is None, message.error()
        assert (message.key(), message.value(), message.offset()) == (b'key', b'kafka\0payload', 0)
    finally:
        stage('Kafka: closing consumer')
        consumer.close()
    print(f'PASS confluent-kafka {kafka.version()[0]} / librdkafka {kafka.libversion()[0]}: '
          'produce and assigned-partition fetch', flush=True)


def run(protocol, build):
    with tempfile.TemporaryDirectory() as workdir:
        stage(f'{protocol}: starting 60-second deadline')
        worker = subprocess.Popen([sys.executable, __file__, protocol, '--build', str(build),
                                   '--worker', workdir], start_new_session=True)
        try:
            return worker.wait(timeout=60)
        except subprocess.TimeoutExpired:
            stage(f'FAIL {protocol}: exceeded 60 seconds')
            return 124
        finally:
            if worker.poll() is None:
                os.killpg(worker.pid, signal.SIGKILL)
                worker.wait()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('protocol', choices=('amqp', 'kafka'))
    parser.add_argument('--build', type=Path, default=Path(__file__).resolve().parents[1] / 'build')
    parser.add_argument('--worker', help=argparse.SUPPRESS)
    args = parser.parse_args()
    build = args.build.resolve()
    if not args.worker:
        sys.exit(run(args.protocol, build))
    if args.protocol == 'amqp':
        with broker(build / 'flowmq', ['MQTT_PORT', 'FLOWMQ_AMQP_PORT'], 'FLOWMQ_AMQP_PORT', args.worker) as port:
            amqp(port)
    else:
        with broker(build / 'flowmq_kafka', ['FLOWMQ_KAFKA_PORT'], 'FLOWMQ_KAFKA_PORT', args.worker) as port:
            kafka_round_trip(port)
